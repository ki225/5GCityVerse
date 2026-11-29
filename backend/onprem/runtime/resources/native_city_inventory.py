from __future__ import annotations

from functools import partial
from backend.onprem.core.time_codec import EVIDENCE_WINDOW, NO_SKEW_WINDOW, age_fresh, seconds
from datetime import datetime, timedelta, timezone
from dataclasses import dataclass
import asyncio
import json
import logging
import math
import time
from backend.onprem.runtime.sources.policy_candidates import (
    _cpu_millicores,
    _memory_mib,
    _native_epoch,
    _ready,
    collect_policy_candidates,
)
from backend.onprem.domain.intents.allocation_ports import BackingCapacityReceipt
from backend.onprem.domain.intents.infrastructure import CityBaselineObservation, CityResourceObservation, digest
from backend.onprem.domain.intents.infrastructure import InfrastructurePolicy
from backend.onprem.core.errors import NativeEvidenceUnavailable
from backend.onprem.runtime.resources import city_deployment_capacity, city_facts_projection, native_city_census


def _source_datetime(value):
    """Preserve an OAM epoch or a RAN ISO clock without inventing read time."""
    if type(value) in (int, float):
        if not math.isfinite(value):
            raise ValueError("Finite native source time required")
        epoch = value
    else:
        epoch = seconds(value)
    return datetime.fromtimestamp(epoch, timezone.utc)


class NativeCityInventory:
    """One inventory identity for census reads, deployment accounting and city projections.

    The delegated operations use this instance directly. A bootstrap observation
    window binds its opening, closing read and deadline to that same instance.
    """

    def __init__(self, *, driver, project_city, policy: InfrastructurePolicy | None = None, namespace=None,
                 repository=None, session_binding_reader=None, required_manifest=None, read_concurrency=1,
                 bootstrap_context=None, observation_sources=None):
        if (policy is not None and type(policy) is not InfrastructurePolicy) or driver is None or not callable(getattr(driver, "read_pods", None)):
            raise ValueError("Native Kubernetes reader and optional commissioned policy required")
        if policy is None and (not isinstance(namespace, str) or not namespace):
            raise ValueError("Explicit candidate namespace required")
        if policy is not None and (not isinstance(required_manifest, (tuple, list))
                or not required_manifest or "mongodb" not in required_manifest
                or len(set(required_manifest)) != len(required_manifest)
                or any(not isinstance(name, str) or not name for name in required_manifest)):
            raise ValueError("Explicit trusted full native workload manifest required")
        self.city_facts = partial(project_city, self)
        self.driver, self.policy = driver, policy
        self.namespace = policy.namespace if policy is not None else namespace
        self.repository = repository
        self.session_binding_reader = session_binding_reader
        self.required_manifest = tuple(required_manifest or ())
        if type(read_concurrency) is not int or not 1<=read_concurrency<=8:
            raise ValueError('Inventory read concurrency must be between one and eight')
        self.read_concurrency=read_concurrency
        self.bootstrap_context=bootstrap_context
        self.observation_sources = observation_sources

    def deployment_capacity(self, *, commission, journal_sources, repository,
                            manifest_binding, accounting_policy, admission_profile,
                            deadline_at, bootstrap_parent_bindings=None,
                            population_reader=None, population_bindings=(), maintenance_cut=None,
                            observation_cut=None, bootstrap_current_basis=None,
                            native_receipt_callback=None, receiver_supi=None):
        """Compute admission capacity against the native census and six writer journals."""
        return city_deployment_capacity.deployment_capacity(self, commission=commission,
            journal_sources=journal_sources, repository=repository, manifest_binding=manifest_binding,
            accounting_policy=accounting_policy, admission_profile=admission_profile,
            deadline_at=deadline_at, bootstrap_parent_bindings=bootstrap_parent_bindings,
            population_reader=population_reader, population_bindings=population_bindings,
            maintenance_cut=maintenance_cut, observation_cut=observation_cut,
            bootstrap_current_basis=bootstrap_current_basis,
            native_receipt_callback=native_receipt_callback, receiver_supi=receiver_supi)

    def _validated_preceding(self, value, *, deadline_at, include_owners, include_configmaps, commission=None):
        return native_city_census._validated_preceding(self, value, deadline_at=deadline_at,
            include_owners=include_owners, include_configmaps=include_configmaps, commission=commission)

    def collect_census(self, *, deadline_at, include_owners=False, include_configmaps=False, preceding=None):
        """Collect a fenced native census, optionally closing a preceding native opening."""
        return native_city_census.collect_census(self, deadline_at=deadline_at,
            include_owners=include_owners, include_configmaps=include_configmaps, preceding=preceding)

    def _bootstrap_capture_bindings(self, commission, receipt, mapping, private_claims,
                                    journal_receipts, parent_bindings):
        return city_facts_projection._bootstrap_capture_bindings(self, commission, receipt, mapping,
            private_claims, journal_receipts, parent_bindings)

    def bootstrap_owned_projection(self, commission, receipt, mapping, private_claims,
                                   journal_receipts, parent_bindings, *, require_all_pods=True):
        """Project ownership of bootstrap targets from the supplied census and journal pairings."""
        return city_facts_projection.bootstrap_owned_projection(self, commission, receipt, mapping,
            private_claims, journal_receipts, parent_bindings, require_all_pods=require_all_pods)


    def _dynamic_nf_facts(self, commission, receipt, snapshot_revision, *, authority,
                          journal_receipt, existing, existing_targets, evidence):
        from backend.onprem.runtime.sources.dynamic_nf_facts import _dynamic_nf_facts
        return _dynamic_nf_facts(self, commission, receipt, snapshot_revision,
            authority=authority, journal_receipt=journal_receipt, existing=existing,
            existing_targets=existing_targets, evidence=evidence)

    def _census_target_bindings(self, receipt, backing_nodes):
        return native_city_census._census_target_bindings(self, receipt, backing_nodes)

    def collect_policy_candidates(self):
        """Read reviewable native pins within the commissioned scope, if any."""
        expected_scope = (self.policy.namespace_uid, self.policy.cluster_uid) if self.policy is not None else None
        return collect_policy_candidates(self.driver, self.namespace, expected_scope=expected_scope)

    def _smf_pod_registry(self, target, row, actual, service_census, source_times=None):
        """Bind the SMF inventory to one exact Kubernetes Pod UID, not a proxy URL."""
        def reject(code):
            logging.getLogger(__name__).warning('SMF Pod-bound census rejected code=%s', code)
            return False
        if target["manifest_entry_id"] != "smf" or not row["ready"] or not isinstance(service_census, dict):
            return reject('target_or_census')
        service = self.driver._read_kubectl("get", "service", "smf", "-o", "json")
        spec = service.get("spec", {})
        selector = spec.get("selector", {})
        ports = spec.get("ports", [])
        if (service.get("metadata", {}).get("namespace") != self.namespace
                or not selector or not any(port.get("port") == 8000 and port.get("targetPort") == 8000
                                           for port in ports)):
            return reject('service_selector_or_port')
        selected = [item for item in actual.values() if all(item["labels"].get(key) == value
                    for key, value in selector.items())]
        if len(selected) != 1 or selected[0]["native_uid"] != row["native_uid"]:
            return reject('selector_uid')
        path = (f"/api/v1/namespaces/{self.namespace}/pods/"
                f"{row['name']}:8000/proxy/nsmf-oam/v1/session-active-inventory")
        direct = self.driver._read_kubectl("get", "--raw", path)
        fresh = self.driver.read_pod(row["name"])
        if (fresh.get("metadata", {}).get("uid") != row["native_uid"]
                or _native_epoch(fresh) != row["native_epoch"] or not _ready(fresh)):
            return reject('pod_changed')
        if (direct.get("source") != "native-smf-active-sessions"
                or direct.get("complete") is not True
                or direct.get("network_scope") != self.policy.network_scope
                or not direct.get("smf_boot_epoch")
                or not isinstance(direct.get("observed_at"), (int, float))
                or not age_fresh(time.time() - direct["observed_at"], NO_SKEW_WINDOW)):
            return reject('direct_shape_or_freshness')
        # Two complete OAM reads have distinct source timestamps.  Compare
        # immutable census identity and exact rows, never those read clocks.
        fields = ("source", "complete", "network_scope", "smf_boot_epoch",
                  "census_revision")
        def rows(value, field):
            items = value.get(field)
            if not isinstance(items, list) or any(not isinstance(entry, dict) for entry in items):
                return None
            stable = [{key: item for key, item in entry.items() if key != "observed_at"}
                      for entry in items]
            return sorted(stable, key=lambda item: json.dumps(item, sort_keys=True))
        matched = (all(direct.get(field) == service_census.get(field) for field in fields)
                and rows(direct, "sessions") is not None
                and rows(direct, "sessions") == rows(service_census, "sessions")
                and rows(direct, "upfs") is not None
                and rows(direct, "upfs") == rows(service_census, "upfs"))
        if not matched:
            differences = [field for field in fields
                           if direct.get(field) != service_census.get(field)]
            differences.extend(field for field in ('sessions', 'upfs')
                               if rows(direct, field) != rows(service_census, field))
            logging.getLogger(__name__).warning('SMF Pod-bound census differing fields=%s', differences)
        elif source_times is not None:
            source_times.append(_source_datetime(direct["observed_at"]))
        return matched if matched else reject('census_identity_or_rows')

    def _verify_required_workloads(self, actual):
        """Require the commissioned controller set and its exact Pod owner chain."""
        deployments = self.driver._read_kubectl("get", "deployments", "-o", "json").get("items", [])
        replicasets = self.driver._read_kubectl("get", "replicasets", "-o", "json").get("items", [])
        statefulsets = self.driver._read_kubectl("get", "statefulsets", "-o", "json").get("items", [])
        required = getattr(self, "required_manifest", ())
        if not required:
            raise ValueError("Commissioned baseline omits a required core or RAN owner")
        expected = set(required)
        by_manifest = {item["manifest_entry_id"]: item for item in self.policy.targets}
        if not expected <= set(by_manifest):
            raise ValueError("Commissioned baseline omits a required core or RAN owner")
        rs_by_uid = {item.get("metadata", {}).get("uid"): item for item in replicasets}
        controllers = {item.get("metadata", {}).get("name"): ("Deployment", item)
                       for item in deployments}
        controllers.update({item.get("metadata", {}).get("name"): ("StatefulSet", item)
                            for item in statefulsets})
        for name in expected:
            kind, controller = controllers.get(name, (None, None))
            if kind != ("StatefulSet" if name == "mongodb" else "Deployment"):
                raise ValueError("Required native workload controller is absent")
            meta, spec, status = (controller.get(field, {}) for field in
                                  ("metadata", "spec", "status"))
            replicas = spec.get("replicas", 1)
            if (not meta.get("uid") or type(replicas) is not int or replicas < 1
                    or status.get("readyReplicas", 0) < replicas
                    or status.get("observedGeneration", 0) < meta.get("generation", 1)):
                raise ValueError("Required native workload controller is not ready")
            target = by_manifest[name]
            pod = actual.get((target["namespace"], target["name"]))
            if pod is None or pod["native_uid"] != target["native_uid"]:
                raise ValueError("Commissioned workload Pod identity changed")
            refs = pod["owner_references"]
            if len(refs) != 1:
                raise ValueError("Required native Pod owner is ambiguous")
            if kind == "StatefulSet":
                owned = refs[0].get("kind") == kind and refs[0].get("uid") == meta["uid"]
            else:
                rs = rs_by_uid.get(refs[0].get("uid"))
                owned = (refs[0].get("kind") == "ReplicaSet" and rs is not None
                         and any(ref.get("kind") == "Deployment" and ref.get("uid") == meta["uid"]
                                 for ref in rs.get("metadata", {}).get("ownerReferences", [])))
            if not owned:
                raise ValueError("Required native Pod owner chain changed")

    def _read_baseline(self, *, operation_id, principal_id, allocation_id, catalog_ref, budget_ref, deadline_at):
        if self.policy is None:
            raise ValueError("Candidate census cannot authorize baseline adoption")
        if any(t.get('binding_mode') == 'commissioned-deployment-owners/v1' for t in self.policy.targets):
            return self._read_bootstrap_baseline(operation_id=operation_id, principal_id=principal_id,
                allocation_id=allocation_id, catalog_ref=catalog_ref, budget_ref=budget_ref, deadline_at=deadline_at)
        snapshot = self.collect_policy_candidates()
        if datetime.now(timezone.utc) > deadline_at:
            raise ValueError("Original baseline read deadline expired")
        actual = {(row["namespace"], row["name"]): row for row in snapshot["pods"]}
        self._verify_required_workloads(actual)
        need_ngap = any("ngap" in row["checks"] for row in self.policy.targets)
        ran = None
        if need_ngap:
            from backend.onprem.runtime.sources.ran import commissioned_readouts
            ran = commissioned_readouts(self.driver)
        need_smf = any("smf_registry" in row["checks"] for row in self.policy.targets)
        upfs = None
        if need_smf:
            reader = self.session_binding_reader
            source = getattr(reader, "current_upfs", None)
            api = getattr(reader, "api", None)
            if source is None or not callable(getattr(source, "proof", None)) or not callable(getattr(api, "active_inventory", None)):
                raise ValueError("Commissioned UPF lifecycle and SMF readers required")
            upfs = source.proof()
            smf_census = api.active_inventory()
            upfs.validate_census(smf_census)
            upfs.finish()
        else:
            smf_census = None
        need_receiver = any("n6_receiver" in row["checks"] for row in self.policy.targets)
        receivers = None
        if need_receiver:
            # The policy identifies explicit commissioned targets, not one
            # permanent receiver for every legacy slice. An uncommissioned
            # run-owned protocol reader remains unknown, never Pod-Ready proof.
            reader = getattr(self, 'run_receiver_reader', None)
            receivers = reader(self.policy.targets, deadline_at) if callable(reader) else {}
        resources = []
        source_times = [snapshot["observed_at"]]
        for target in self.policy.targets:
            row = actual.get((target["namespace"], target["name"]))
            if row is None:
                raise ValueError("Commissioned native Pod is absent")
            resource_sources = [snapshot["observed_at"]]
            checks = {check: None for check in target["checks"]}
            checks["identity"] = row["native_uid"] == target["native_uid"]
            checks["configuration"] = (row["configuration_digest"] == target["configuration_digest"]
                                       and row["image_digest"] == target["image_digest"])
            if "kubernetes_ready" in checks:
                checks["kubernetes_ready"] = row["ready"]
            if "ngap" in checks:
                proof = (ran or {}).get(target["resource_id"], {})
                checks["ngap"] = (proof.get("ngapAssociated") is True
                                  and proof.get("podUid") == row["native_uid"]
                                  and proof.get("available") is True)
                if checks["ngap"]:
                    resource_sources.append(_source_datetime(proof["observedAt"]))
            if "smf_registry" in checks:
                if target["kind"] == "upf":
                    binding = (upfs.bindings() if upfs is not None else {}).get(target["resource_id"])
                    checks["smf_registry"] = bool(binding and binding.get("pod_uid") == row["native_uid"]
                                                  and binding.get("kernel_epoch"))
                elif target["kind"] == "core" and target["manifest_entry_id"] == "smf":
                    checks["smf_registry"] = self._smf_pod_registry(
                        target, row, actual, smf_census, resource_sources)
                if checks["smf_registry"] and smf_census is not None:
                    resource_sources.append(_source_datetime(smf_census["observed_at"]))
            if "n6_receiver" in checks:
                observed_receiver = (receivers or {}).get(target['resource_id'])
                if observed_receiver is not None:
                    receiver_at = _source_datetime(observed_receiver['observed_at'])
                    if (not observed_receiver.get('evidence_ref')
                            or not age_fresh((datetime.now(timezone.utc)-receiver_at).total_seconds(), NO_SKEW_WINDOW)):
                        raise ValueError('Current run-owned receiver proof unavailable')
                    checks['n6_receiver'] = (observed_receiver.get('native_uid') == row['native_uid']
                                             and observed_receiver.get('ready') is True)
                    resource_sources.append(receiver_at)
            # Other checks require their own native reader; an unknown verdict
            # must never be converted into a successful baseline adoption.
            resource_at = min(resource_sources)
            source_times.append(resource_at)
            resources.append(CityResourceObservation(
                resource_id=target["resource_id"], kind=target["kind"],
                management_mode=target["management_mode"], native_scope=target["namespace"],
                native_uid=row["native_uid"], native_epoch=row["native_epoch"] or "unavailable",
                configuration_digest=row["configuration_digest"], ready=row["ready"],
                checks=checks, observed_at=resource_at,
                evidence_ref=digest(row), site_id=target["site_id"], node_id=target["node_id"]))
        nodes = {row["uid"]: row for row in snapshot["nodes"]}
        backing = []
        for expected in self.policy.backing:
            node = nodes.get(expected["backing_uid"])
            if node is None or not node["ready"] or not node["boot_id"]:
                raise ValueError("Commissioned backing node is unavailable")
            backing.append(BackingCapacityReceipt(
                backing_id=expected["backing_id"], backing_uid=node["uid"],
                cpu_millicores=min(node["cpu_millicores"], expected["cpu_millicores"]),
                memory_mib=min(node["memory_mib"], expected["memory_mib"]),
                evidence_ref=digest(node), observed_at=snapshot["observed_at"]))
        oldest = min(source_times)
        closed_at = datetime.now(timezone.utc)
        if closed_at > deadline_at:
            raise ValueError("Native baseline read deadline expired")
        if any(not age_fresh((closed_at - source_at).total_seconds(), EVIDENCE_WINDOW)
               for source_at in source_times):
            raise NativeEvidenceUnavailable("Native baseline source evidence expired during read")
        return CityBaselineObservation(
            operation_id=operation_id, principal_id=principal_id, allocation_id=allocation_id,
            catalog_ref=catalog_ref, budget_ref=budget_ref, manifest_digest=self.policy.manifest_digest,
            namespace_uid=snapshot["namespace_uid"], network_scope=self.policy.network_scope,
            observed_at=oldest, evidence_ref=digest({
                "source": snapshot["evidence_ref"], "observed_at": snapshot["observed_at"],
                "source_observed_at": oldest,
                "operation_id": operation_id, "principal_id": principal_id,
                "allocation_id": allocation_id, "catalog_ref": catalog_ref, "budget_ref": budget_ref}),
            complete=len(resources) == len(self.policy.targets), resources=tuple(resources), backing=tuple(backing))

    def _read_bootstrap_baseline(self, *, operation_id, principal_id, allocation_id,
                                 catalog_ref, budget_ref, deadline_at):
        """Adopt only the current common collector's exact commissioned owners.

        Logical dynamic targets never become static Pod pins. The same complete
        native/protocol cut and persisted deployment claims used by bootstrap
        resolve them for this read; no registry or generation fallback exists.
        """
        from backend.onprem.domain.evidence.bootstrap import BootstrapCensus
        context=self.bootstrap_context
        if context is None or context.ue_controller.driver is not self.driver or self.observation_sources is None:
            raise ValueError('Formal bootstrap baseline source required')
        commission=context.bootstrap_commission
        context.city_deployment_authority(ownership=False)
        sources = self.observation_sources()
        if (any(getattr(sources['inventory'].policy,key) != getattr(self.policy,key) for key in (
                    'targets','backing','network_scope','namespace','namespace_uid','cluster_uid'))
                or catalog_ref != dict(self.policy.catalog_ref)
                or budget_ref != dict(self.policy.budget_ref)):
            raise ValueError('Formal baseline commissioning policy differs')
        cutoff=min(deadline_at,datetime.now(timezone.utc)+timedelta(
            milliseconds=commission.observation_operation_timeout_ms))
        from contextlib import nullcontext
        execution_scope = getattr(context, 'city_deployment_execution_scope', None)
        if commission.execution_reader is not None and not callable(execution_scope):
            raise ValueError('Formal baseline execution scope required')
        # The same bounded proof must cover census and owner interpretation.
        # Policy/scope still use the CURRENT commission; core claims retain the
        # one proven execution identity, never an either-digest fallback.
        with execution_scope(cutoff) if callable(execution_scope) else nullcontext():
            execution_digest = commission.execution_digest
            census=context.city_bootstrap.ports.read_census(commission,
                deadline=time.monotonic()+max(0,(cutoff-datetime.now(timezone.utc)).total_seconds()),
                current_protocol=True)
            if type(census) is not BootstrapCensus:
                raise ValueError('Typed current bootstrap baseline required')
            # Runtime adoption is not bootstrap completion: existing PDU sessions
            # and applications remain factual, not a reason to assert their absence.
            census._inspect_scope(commission,now=time.time())
            if (not census.complete or any(t.state != 'ready' for t in census.targets)
                    or not census.source_cut_json or census.city_snapshot is None
                    or datetime.now(timezone.utc) >= cutoff):
                raise ValueError('Complete closed bootstrap baseline unavailable')
            cut=json.loads(census.source_cut_json)
            owners=census.city_owner_projection
            if (type(owners) is not dict or owners.get('revision') != census.revision
                    or any(type(owners.get(k)) is not dict for k in ('targets','bindings','claims','claim_revisions'))):
                raise ValueError('Current closed commissioned owner projection required')
            targets,bindings=owners['targets'],owners['bindings']
            if owners.get('pending') != ():
                raise ValueError('Pending core workload cannot be adopted')
            actual={p['uid']:p for p in cut['native']['pods']}
            declared={t['manifest_entry_id']:t for t in self.policy.targets}
            mapping={row['workloadName']:row for row in sources['manifest_binding']['workloads']}
            health={t.target_id:t for t in census.targets}
            if set(targets) != set(declared) or set(mapping) != set(declared):
                raise ValueError('Complete commissioned baseline target set required')
            snapshot=census.city_snapshot
            if snapshot.snapshot_revision != census.revision or snapshot.evidence.completeness != 'complete':
                raise ValueError('Current city baseline protocol source differs')
            observed=datetime.fromtimestamp(census.observed_at,timezone.utc)
            resources=[]
            for name,target in targets.items():
                pin=declared[name]; binding=bindings[target['resource_id']]
                pod=actual.get(target['native_uid'])
                check=health.get(mapping[name]['componentId'])
                claim_id=owners['claims'].get(target['resource_id'])
                claim=cut['claims'].get(claim_id)
                if (claim is None or claim.get('id') != claim_id or claim.get('status') != 'committed'
                        or claim.get('revision') != owners['claim_revisions'].get(claim_id)
                        or claim.get('owner_kind') != 'bootstrap' or claim.get('owner_ref') != execution_digest
                        or binding.get('observed_pod_uid') != target['native_uid']
                        or target['resource_id'] != pin['resource_id']):
                    raise ValueError('Closed commissioned owner claim or UID differs')
                if (pod is None or check is None or check.state != 'ready'
                        or binding['existence'] != 'present'
                        or any(binding.get(k) is not True for k in ('identity_matches','configuration_matches','image_matches'))
                        or not pod['kubernetes_ready']):
                    raise ValueError('Exact ready baseline owner proof unavailable')
                if set(pin['checks']) - {'identity','configuration','kubernetes_ready','ngap','smf_registry'}:
                    raise ValueError('Baseline check has no current commissioned source')
                checks=dict(identity=binding['identity_matches'],configuration=binding['configuration_matches'],
                    kubernetes_ready=pod['kubernetes_ready'])
                if 'ngap' in pin['checks']:
                    # The retained policy key means reciprocal commissioned N2
                    # SCTP transport only. NG Setup remains explicitly unknown in
                    # NgapAssociation; neither Ready nor UE state substitutes it.
                    gnbs=[g for g in snapshot.gnb_instances or () if g.instance_id==target['resource_id']
                        and g.pod_uids==(pod['uid'],)]
                    amfs={n.instance_id:n for n in snapshot.nf_instances or () if n.nf_type=='AMF'}
                    bootstrap = commission.compiled['bootstrap']
                    configurations = {bootstrap['selectedGnbId']: bootstrap['gnbConfiguration'],
                                      **bootstrap.get('gnbConfigurations', {})}
                    expected_n2 = configurations[mapping[name]['componentId']]['gnb']
                    associations=[a for a in snapshot.ngap_associations or ()
                        if len(gnbs)==1 and a.gnb_instance_id==gnbs[0].instance_id
                        and a.gnb_incarnation==gnbs[0].incarnation and a.gnb_pod_uid==pod['uid']
                        and a.amf_instance_id in amfs and a.amf_incarnation==amfs[a.amf_instance_id].incarnation
                        and amfs[a.amf_instance_id].pod_uids==(a.amf_pod_uid,)
                        and (a.gnb_address,a.amf_address,a.gnb_port,a.amf_port)==(
                            expected_n2['ranN2Ip'],expected_n2['amfN2Ip'],
                            expected_n2['ranN2Port'],expected_n2['amfN2Port'])
                        and a.basis=='reciprocal-n2-sctp' and a.ng_setup_state=='unknown'
                        and a.evidence.source=='commissioned-native-ngap/v1'
                        and a.evidence.revision==snapshot.snapshot_revision
                        and a.evidence.completeness=='complete' and a.evidence.evidence_refs]
                    checks['ngap']=len(associations)==1
                if 'smf_registry' in pin['checks']:
                    nfs=[nf for nf in snapshot.nf_instances or () if nf.instance_id == target['resource_id']
                        and nf.pod_uids == (pod['uid'],) and nf.state.health == 'healthy']
                    nfs_by_id={nf.instance_id:nf for nf in snapshot.nf_instances or ()}
                    associations=[]
                    for association in snapshot.pfcp_associations or ():
                        upf=nfs_by_id.get(association.upf_instance_id);smf=nfs_by_id.get(association.smf_instance_id)
                        if (upf is not None and smf is not None and association.associated is True
                                and association.upf_incarnation == upf.incarnation
                                and association.smf_incarnation == smf.incarnation
                                and target['resource_id'] in (upf.instance_id,smf.instance_id)
                                and association.evidence.source == 'native-candidate-observation/v1'
                                and association.evidence.completeness == 'complete'
                                and association.evidence.revision == snapshot.snapshot_revision
                                and association.evidence.evidence_refs):
                            associations.append(association)
                    checks['smf_registry']=len(nfs)==1 and bool(associations)
                if any(checks.get(key) is not True for key in pin['checks']):
                    raise ValueError('Required current baseline protocol proof unavailable')
                resources.append(CityResourceObservation(resource_id=pin['resource_id'],kind=pin['kind'],
                    management_mode=pin['management_mode'],native_scope=self.namespace,native_uid=pod['uid'],
                    native_epoch=pod['native_epoch'],configuration_digest=pod['configuration_digest'],
                    ready=True,checks={key:checks[key] for key in pin['checks']},observed_at=observed,
                    evidence_ref=digest(dict(census=census.revision,owner=binding,health=check.evidence_ref)),
                    site_id=pin['site_id'],node_id=pod['node_name']))
            nodes={n['uid']:n for n in cut['native']['nodes']};backing=[]
            for pin in self.policy.backing:
                node=nodes.get(pin['backing_uid'])
                if (node is None or not any(c.get('type')=='Ready' and c.get('status')=='True'
                        for c in node['conditions']) or not node['boot_id']):
                    raise ValueError('Current baseline backing proof unavailable')
                backing.append(BackingCapacityReceipt(backing_id=pin['backing_id'],backing_uid=node['uid'],
                    cpu_millicores=min(_cpu_millicores(node['allocatable']['cpu']),pin['cpu_millicores']),
                    memory_mib=min(_memory_mib(node['allocatable']['memory']),pin['memory_mib']),
                    evidence_ref=digest(node),observed_at=observed))
            if datetime.now(timezone.utc) >= cutoff:
                raise ValueError('Original baseline observation deadline expired')
            return CityBaselineObservation(operation_id=operation_id,principal_id=principal_id,
                allocation_id=allocation_id,catalog_ref=catalog_ref,budget_ref=budget_ref,
                manifest_digest=self.policy.manifest_digest,namespace_uid=self.policy.namespace_uid,
                network_scope=self.policy.network_scope,observed_at=observed,
                evidence_ref=digest(dict(census=census.revision,sources=cut,operation=operation_id)),
                complete=True,resources=tuple(resources),backing=tuple(backing))

    async def read_baseline(self, *, operation_id, principal_id, allocation_id, catalog_ref, budget_ref, deadline_at):
        return await asyncio.to_thread(self._read_baseline, operation_id=operation_id,
            principal_id=principal_id, allocation_id=allocation_id, catalog_ref=catalog_ref,
            budget_ref=budget_ref, deadline_at=deadline_at)

    async def backing_capacity(self, backing_id, *, deadline_at):
        receipt = await self.read_baseline(operation_id="capacity-read", principal_id="operator-policy",
                                     allocation_id="capacity-read", catalog_ref=self.policy.catalog_ref,
                                     budget_ref=self.policy.budget_ref, deadline_at=deadline_at)
        return next(item for item in receipt.backing if item.backing_id == backing_id)

    async def resource_context(self, allocation_id, identifiers, *, deadline_at):
        if self.repository is None or self.policy is None:
            raise ValueError("Commissioned city inventory repository required")
        raw = await asyncio.to_thread(self.repository.read_context, allocation_id)
        owner = raw["allocation"]
        baseline = await self.read_baseline(
            operation_id="context-" + allocation_id, principal_id=owner["principal_id"],
            allocation_id=allocation_id, catalog_ref=owner["payload"]["catalog_ref"],
            budget_ref=owner["payload"]["budget_ref"], deadline_at=deadline_at)
        observed = {row.resource_id: row for row in baseline.resources}
        declared = {row["id"]: row for row in raw["resources"]}
        requested = tuple(identifiers)
        if len(set(requested)) != len(requested):
            raise ValueError("Duplicate city resource census request")
        items = {}
        for resource_id in requested:
            row, native = declared.get(resource_id), observed.get(resource_id)
            if row is None or native is None:
                continue
            pinned = row["payload"]
            same = all(pinned.get(field) == getattr(native, field) for field in
                       ("native_uid", "native_epoch", "configuration_digest"))
            ready = same and native.ready and all(value is True for value in native.checks.values())
            leases = [lease for lease in raw["leases"] if lease.get("resource_id") == resource_id
                      and lease.get("status") != "released"]
            items[resource_id] = {
                "existence": "present" if same else "unknown",
                "readiness": "ready" if ready else "unknown",
                "nativeRef": {"uid": native.native_uid, "epoch": native.native_epoch,
                              "configurationDigest": native.configuration_digest} if same else None,
                "consumerCount": len(leases), "nativeDependencyCount": None,
                "observedAt": native.observed_at.isoformat(), "evidenceRef": native.evidence_ref,
            }
        return {"censusScope": "city", "allocationId": allocation_id,
                "complete": len(items) == len(requested), "items": items,
                "observedAt": baseline.observed_at.isoformat(), "evidenceRef": baseline.evidence_ref}


@dataclass(frozen=True)
class NativeCityPorts:
    """One explicit native bundle for the application composition root."""

    inventory: object
    demand: object
    release_port: object
    verifier: object
    driver: object
    round_ledger: object

    def commissioned(self):
        required = ((self.inventory, "read_baseline"), (self.inventory, "backing_capacity"),
                    (self.inventory, "resource_context"), (self.demand, "prepare_demand"),
                    (self.demand, "observe_demand"), (self.demand, "session_context"),
                    (self.release_port, "release"), (self.release_port, "readback"),
                    (self.verifier, "verify"),
                    (getattr(self.round_ledger, "authority", None), "claim_city_native_dispatch"),
                    (getattr(self.round_ledger, "authority", None), "finish_city_native_dispatch"),
                    (self.driver, "bind_city_native_dispatch"))
        return (all(callable(getattr(port, method, None)) for port, method in required)
                and self.release_port.commissioned() is True
                and self.verifier.commissioned() is True
                and getattr(self.driver, '_city_native_dispatch', None) is not None)

    def bind_runtime(self, coordinator):
        if coordinator is None or getattr(coordinator, "resources", None) is None:
            raise ValueError("Commissioned city round coordinator required")
        self.driver.bind_city_native_dispatch(self.round_ledger.authority,
            self.round_ledger.queries.control_snapshot)
