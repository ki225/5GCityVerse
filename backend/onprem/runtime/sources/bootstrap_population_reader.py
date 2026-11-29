"""Bind the commissioned population reader to its subscriber credentials."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceUnavailable

from datetime import datetime, timezone
import hashlib
import json
import time


class CommissionedPopulationSourceReader:
    """Resolve native sources only through exact dispatched controller ownership.

    None is an unbound source, never an invented Pod name or an empty protocol
    reply. Only the phase reader's independent physical absence proof can use it.
    Each read closes the same claim/owner/Pod incarnation fence before returning.
    """
    def __init__(self, context, configuration, inventory, mapping, driver, template, source_targets,
                 ):
        self.context, self.configuration = context, configuration
        self.inventory, self.mapping, self.driver = inventory, mapping, driver
        self.template, self.source_targets = template, dict(source_targets)
        from backend.onprem.runtime.ue.registration_evidence import (
            RegistrationEvidenceReader)
        self.reader_type = RegistrationEvidenceReader

    @property
    def config(self):
        """Immutable commissioned scope; Pod identities still require _resolve."""
        return self.template

    def for_bootstrap(self, *, native_window=None, focused_supi=None):
        result = type(self)(self.context, self.configuration, self.inventory, self.mapping, self.driver,
            self.template, self.source_targets)
        result.native_window = native_window
        result.focused_supi = focused_supi
        return result

    def _resolve(self, deadline, *, native_receipt=None):
        from contextlib import nullcontext
        from datetime import timedelta
        scope = getattr(self.context, 'city_deployment_execution_scope', None)
        deadline_at = datetime.now(timezone.utc) + timedelta(seconds=max(0, deadline-time.monotonic()))
        with scope(deadline_at) if scope is not None else nullcontext():
            return self._resolve_captured(deadline, native_receipt=native_receipt)

    def _resolve_captured(self, deadline, *, native_receipt=None):
        from dataclasses import replace
        from datetime import timedelta
        from backend.onprem.domain.evidence.registration import runtime_image_matches
        from backend.onprem.runtime.sources.bootstrap_configuration import (
            deployment_plan,
            committed_manifest_equal,
        )
        from backend.onprem.domain.intents.bootstrap_continuation import require
        from infrastructure.onprem.city_compiler.admission import spec_leaf_digests
        commission = self.context.bootstrap_commission
        deployment = self.context.city_deployment_configuration
        self.configuration.read()
        _, _, creates, _ = deployment_plan(deployment)
        window = getattr(self, 'native_window', None)
        receipt = (native_receipt if native_receipt is not None else
            window.opening(commission, self.inventory, owners=True) if window is not None else
            self.inventory.collect_census(deadline_at=datetime.now(timezone.utc)
                + timedelta(seconds=max(0, deadline-time.monotonic())), include_owners=True))
        require(receipt.get('complete') is True and receipt.get('ownersComplete') is True
            and receipt.get('scope', {}).get('context') == commission.context
            and receipt.get('scope', {}).get('namespace') == commission.namespace,
            'Complete native source owner census required')
        controllers = {c['uid']: c for rows in receipt['controllers'].values() for c in rows}
        require(len(controllers) == sum(len(rows) for rows in receipt['controllers'].values()),
            'Ambiguous native controller UID')
        def owner(value):
            owners = [o for o in value['owner_references'] if o.get('controller') is True]
            require(len(owners) <= 1, 'Ambiguous native source ownership')
            if not owners:
                return None
            ref = owners[0]
            actual = controllers.get(ref.get('uid'))
            require(actual is not None and (actual['kind'], actual['name'], actual['namespace']) ==
                (ref.get('kind'), ref.get('name'), commission.namespace), 'Native source owner chain missing')
            return actual
        bindings, fence = {}, []
        for target in self.template.targets:
            component = self.source_targets[target.logical_id]
            matches = [r for r in self.mapping['workloads'] if r['componentId'] == component]
            require(len(matches) == 1, 'Unique commissioned source workload required')
            mapped = matches[0]
            entries = [(item, document) for item, document in creates if
                (item['kind'], item['name'], item['bootstrapTarget']) ==
                (mapped['workloadKind'], mapped['workloadName'], component)]
            require(len(entries) == 1, 'Source requires exact commissioned create claim')
            item, manifest = entries[0]
            require(item['kind'] in {'Deployment', 'StatefulSet'}, 'Controller-backed native source required')
            operation = commission.execution_digest + ':' + item['bootstrapKind'] + ':' + component
            claim_id = 'bootstrap-' + hashlib.sha256((operation + ':' + item['kind'] + ':' + item['name']).encode()).hexdigest()[:40]
            claim = self.context.city_allocation_repository.deployment_claim(claim_id)
            roots = [c for c in controllers.values() if (c['kind'], c['name'], c['namespace']) ==
                (item['kind'], item['name'], commission.namespace)]
            require(len(roots) <= 1, 'Ambiguous native source controller')
            if not roots:
                require(claim is None, 'Missing controller with unresolved or retained dispatch claim')
                bindings[target.logical_id] = replace(target, pod_name=None)
                fence.append((target.logical_id, None))
                continue
            root = roots[0]
            require(claim is not None and claim['status'] == 'committed'
                and claim['owner_kind'] == 'bootstrap' and claim['owner_ref'] == commission.execution_digest
                and claim['operation_id'] == operation
                and claim['target_key'] == '/'.join((commission.context, commission.namespace, item['kind'], item['name']))
                and claim['payload'].get('pod_uid') == root['uid'] and root['replicas'] == 1
                and not root['deletion_timestamp'], 'Native source controller is not the exact committed child')
            commission.inspect_execution_claim(claim)
            request = claim['payload']['request']
            expected = self.context.city_allocation_repository.effective_deployment_manifest(claim_id)
            retired = self.context.city_allocation_repository.deployment_revision_predecessors(claim_id)
            # The existing executor must have dispatched precisely this plan,
            # with only its deterministic immutable ownership labels added.
            from copy import deepcopy
            desired = deepcopy(manifest)
            labels = {'cityverse.io/deployment-claim': claim_id, 'cityverse.io/deployment-owner': 'bootstrap'}
            desired['metadata'].setdefault('labels', {}).update(labels)
            desired['spec']['template'].setdefault('metadata', {}).setdefault('labels', {}).update(labels)
            require(committed_manifest_equal(desired, expected)
                and all(root['role_labels'].get(k) == v for k,v in labels.items()),
                'Native source claim differs from exact plan')
            leaves = spec_leaf_digests(expected['spec']['template']['spec'])
            from backend.onprem.domain.intents.pod_spec import matches_pod_spec_leaves
            require(matches_pod_spec_leaves(leaves, root['template_leaves']), 'Native source controller template drift')
            nodes = [n for n in receipt['nodes'] if n['uid'] == request['node_uid'] and n['name'] == request['node_name']]
            require(len(nodes) == 1, 'Native source host incarnation differs')
            children = []
            replica_sets = []
            for c in controllers.values():
                if c['kind'] == 'ReplicaSet' and any(o.get('uid') == root['uid'] for o in c['owner_references']):
                    retired_match = (c['replicas'] == 0 and not any(any(o.get('uid') == c['uid']
                        for o in p['owner_references']) for p in receipt['pods']) and any(
                        matches_pod_spec_leaves(spec_leaf_digests(old['spec']['template']['spec']),
                            c['template_leaves']) for old in retired))
                    require(owner(c) == root and not c['deletion_timestamp']
                        and c['replicas'] in {0,1}
                        and (matches_pod_spec_leaves(leaves, c['template_leaves']) or retired_match)
                        and all(c['role_labels'].get(k) == v for k,v in labels.items()),
                        'Native source ReplicaSet chain or template differs')
                    replica_sets.append(c)
            active_replica_sets = [r for r in replica_sets if r['replicas'] == 1]
            require(item['kind'] != 'Deployment' or len(active_replica_sets) == 1,
                    'Unique active native source ReplicaSet required')
            for pod in receipt['pods']:
                refs = pod['owner_references']
                linked = any(o.get('uid') in {root['uid'], *(r['uid'] for r in replica_sets)} for o in refs)
                marked = pod['role_labels'].get('cityverse.io/deployment-claim') == claim_id
                if not linked and not marked:
                    continue
                direct = owner(pod)
                actual_root = owner(direct) if direct is not None and direct['kind'] == 'ReplicaSet' else direct
                require(actual_root == root and (item['kind'] != 'Deployment'
                        or direct == active_replica_sets[0])
                    and not pod['deletion_timestamp'] and pod['node_name'] == nodes[0]['name']
                    and matches_pod_spec_leaves(leaves, pod['spec_leaves'], admitted=True,
                        admission_actual=pod.get('admission_spec_leaves'))
                    and all(pod['role_labels'].get(k) == v for k,v in labels.items()),
                    'Native source Pod owner placement or template differs')
                children.append(pod)
            require(len(children) == 1, 'Unique materialized native source Pod required')
            pod = children[0]
            containers = [c for c in pod['containers'] if c['name'] == target.container]
            statuses = [c for c in pod['container_statuses'] if c['name'] == target.container]
            require(len(containers) == len(statuses) == 1 and containers[0]['image'] == target.image
                and runtime_image_matches(statuses[0]['image_id'], target.runtime_image_id)
                and statuses[0]['container_id'] and statuses[0]['state'].get('running')
                and type(statuses[0]['restart_count']) is int, 'Native source image incarnation unavailable')
            read_pair = {}
            if target.role == 'gnb':
                # The API's loopback binding is part of the pinned gNB config.
                # Authorize its reader from the already-validated claim/template,
                # never from a container name observed in an arbitrary Pod.
                readers = [c for c in expected['spec']['template']['spec']['containers']
                           if c.get('name') == 'gnb-evidence']
                require(len(readers) == 1, 'Exact commissioned gNB evidence sidecar required')
                read_pair = dict(read_container=readers[0]['name'], read_image=readers[0]['image'])
                require(target.read_container in (None, read_pair['read_container'])
                    and target.read_image in (None, read_pair['read_image']),
                    'gNB evidence sidecar differs from commissioned template')
            bindings[target.logical_id] = replace(target, pod_name=pod['name'], **read_pair)
            fence.append((target.logical_id, claim, nodes[0]['uid'], root, replica_sets, pod))
        self.configuration.read()
        deployment.read()
        config = replace(self.template, amf=bindings[self.template.amf.logical_id],
            gnb=bindings[self.template.gnb.logical_id],
            additional_gnbs=tuple(replace(row, target=bindings[row.target.logical_id])
                                  for row in self.template.additional_gnbs),
            smfs=tuple(bindings[t.logical_id] for t in self.template.smfs))
        return config, json.dumps(fence, sort_keys=True, separators=(',', ':'))

    def _observe(self, method, args, kwargs, *, native_opening=None, owner_checks=None):
        config, opening = (self._resolve(kwargs['deadline']) if native_opening is None else
                           self._resolve(kwargs['deadline'], native_receipt=native_opening))
        reader = self.reader_type(self.driver, config,
            registration_profile=self.context.bootstrap_commission.registration)
        from dataclasses import replace
        proofs = self._ran_proofs(config, kwargs['deadline'])
        focused_supi = getattr(self, 'focused_supi', None)
        if method == 'observe_population' and focused_supi is not None:
            kwargs = dict(kwargs, focused_supi=focused_supi)
        result = getattr(reader, method)(*args, **kwargs)
        result = replace(result, ran_readout=proofs[0][1] if proofs else None,
                         additional_ran_readouts=tuple(proof for _, proof in proofs[1:]))
        def close(native_receipt=None):
            _, closing = (self._resolve(kwargs['deadline']) if native_receipt is None else
                self._resolve(kwargs['deadline'], native_receipt=native_receipt))
            if opening != closing:
                raise EvidenceUnavailable('Native source claim or owner incarnation changed during capture')
        window = getattr(self, 'native_window', None)
        if owner_checks is not None:
            owner_checks.append(close)
        elif window is None:
            close()
        else:
            # A candidate frame cannot leave bootstrap_capture until the fresh
            # physical closing invokes this owner/claim fence successfully.
            window.check_on_close(close)
        return result

    def observe_population(self, bindings, *, deadline, focused_supi=None):
        options = {'focused_supi': focused_supi} if focused_supi is not None else {}
        return self._observe('observe_population', (bindings,), dict(deadline=deadline, **options))

    def observe_population_in_inventory(self, bindings, *, deadline, native_opening, owner_checks):
        return self._observe('observe_population', (bindings,), dict(deadline=deadline),
                             native_opening=native_opening, owner_checks=owner_checks)

    def _ran_proofs(self, config, deadline):
        from backend.onprem.runtime.sources.ran import read_commissioned_ngap_group
        bootstrap = self.context.bootstrap_commission.compiled['bootstrap']
        configurations = {**bootstrap.get('gnbConfigurations', {}),
                          bootstrap['selectedGnbId']: bootstrap['gnbConfiguration']}
        stations = [(target, configurations[self.source_targets[target.logical_id]]['gnb'])
                    for target in config.gnb_targets if config.amf.pod_name and target.pod_name]
        return read_commissioned_ngap_group(self.driver, config, stations, deadline=deadline)

    def read_ran(self, *, deadline):
        """Resolve and fence each commissioned gNB against its own N2 endpoints."""
        from backend.onprem.core.time_codec import timestamp
        config, opening = self._resolve(deadline)
        compiled = self.context.bootstrap_commission.compiled
        proofs = self._ran_proofs(config, deadline)
        _, closing = self._resolve(deadline)
        if opening != closing:
            raise EvidenceUnavailable('Native RAN owner incarnation changed during capture')
        def identity(value):
            return dict(zip(('podUid','containerId','imageId','restartCount'), value))
        cells = {g['id']: g for g in compiled['city']['gnbs']}
        result = {}
        for target, proof in proofs:
            identifier = self.source_targets[target.logical_id]
            cell = cells[identifier]
            result[identifier] = dict(proof, gnbId=identifier, cellId=identifier,
                app=cell['workload'], container=target.container, podName=target.pod_name,
                endpoint=cell['workload'], serviceIds=tuple(cell['serviceIds']),
                podUid=proof['gnbIdentity'][0], gnbIncarnation=identity(proof['gnbIdentity']),
                amfIncarnation=identity(proof['amfIdentity']), observedAt=timestamp(proof['observedAt']),
                available=True, ngapAssociated=True, ngSetupState='unknown', basis='reciprocal-n2-sctp')
        return result

    def observe_phase_population(self, commission, bindings, **kwargs):
        return self._observe('observe_phase_population', (commission, bindings), kwargs)


class BootstrapPhasePopulationReader:
    """Narrow adapter for actual physically absent residents during bootstrap.

    The native reader still probes every present AMF/RAN/SMF source. This class
    never catches an HTTP error or supplies an empty response on its behalf.
    """
    def __init__(self, reader, commission, physical_absence, source_targets):
        self.reader, self.config = reader, reader.config
        self.commission, self.physical_absence = commission, physical_absence
        self.source_targets = source_targets

    def observe_population(self, bindings, *, deadline):
        return self.reader.observe_phase_population(self.commission, bindings, deadline=deadline,
            physical_absence=self.physical_absence, source_targets=self.source_targets)

import re
from pathlib import Path


def credentials(path: Path):
    groups = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(groups, list) or len(groups) != 4 or any(
        not isinstance(group, dict) or any(not isinstance(group.get(key), str) or not re.fullmatch(r"[0-9a-fA-F]{32}", group[key]) for key in ("key", "opc"))
        for group in groups
    ):
        raise ValueError("Credential Secret must contain four key/opc groups, each 32 hex digits")
    return groups
