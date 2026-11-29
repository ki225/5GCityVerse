from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from dataclasses import asdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import ContextVar
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import json
import logging
import re
import time
from threading import Lock, get_ident
from backend.onprem.core.native_dispatch import KubeadmMutationKind, NativeDispatchNotSent
from backend.onprem.runtime.ue.registration_watch import (
    ResidentBatchHostWatch,
    ResidentBatchNativeBinding,
    ResidentBatchPodWatch,
)
from backend.onprem.runtime.ue.registration_driver import ResidentFreeRanKubeadmDriver
from backend.onprem.runtime.ue.registration_driver import bootstrap_registration_manifest


class ResidentRegistrationBatchAdapter:
    """Use commissioned resident manifests and native reads for the batch scheduler."""

    def __init__(self, context, *, base, commission, active_batch, final_guard, claim_identity):
        self.context = context
        self.base = base
        self.commission = commission
        self.active_batch = active_batch
        self.final_guard = final_guard
        self.claim_identity = claim_identity
        self._active_admission = ContextVar('resident_batch_current_admission', default=None)
        self._verified_images = set()
        self._image_lock = Lock()

    @staticmethod
    def _require(condition, reason, error_type=EvidenceConflict):
        if not condition:
            raise error_type(reason)

    @classmethod
    def _deadline_at(cls, deadline):
        remaining = deadline - time.monotonic()
        cls._require(remaining > 0, 'Resident batch operation deadline expired', EvidenceUnavailable)
        return datetime.now(timezone.utc) + timedelta(seconds=remaining)

    @contextmanager
    def admission_scope(self):
        self._require(self._active_admission.get() is None,
                      'Current registration batch writer scope already active', EvidenceUnavailable)
        with self.base.writer_fence():
            token = self._active_admission.set((object(), get_ident()))
            try:
                yield
            finally:
                self._active_admission.reset(token)

    def _resident_record(self):
        self.context.city_deployment_authority()
        population = self.context.resident_population
        population.check_bootstrap(self.commission.binding, require_bound=True)
        record = population.bootstrap_record()
        self._require(not record['schedule'].get('activeTarget'), 'Legacy resident dispatch is unresolved')
        return record

    @staticmethod
    def _revisions(record):
        return record['populationRevision'], record['allocationRevision']

    def _driver(self):
        driver = self.context.ue_controller.driver
        self._require(type(driver) is ResidentFreeRanKubeadmDriver
                      and driver._final_mutation_guard is self.final_guard
                      and (driver.context, driver.namespace) == (self.commission.context, self.commission.namespace),
                      'Resident batch native driver is not commissioned', EvidenceIntegrityFault)
        return driver

    def _target_manifest(self, ue_id, record):
        operation = self.commission.digest + ':ue:' + ue_id
        return bootstrap_registration_manifest(
            self.context.city_bootstrap.registration_manifest(ue_id, record), operation)

    def _verify_image(self, image):
        immutable = re.fullmatch(r'[^@]+@sha256:[0-9a-f]{64}', image) is not None
        with self._image_lock:
            if image not in self._verified_images:
                self.base.artifact_admission(image)
                if immutable:
                    self._verified_images.add(image)

    def preverify_artifact(self):
        self._verify_image(self.commission.registration.image)

    @staticmethod
    def _source_fence(frame):
        return tuple(sorted({(row.source, row.target_id, row.pod_identity, row.process_incarnation)
                             for row in frame.source_receipts}))

    def _host_pod_facts(self, pod):
        from backend.onprem.domain.capacity.pod_requests import pod_requests
        amount = pod_requests(pod)
        return (pod['uid'], pod['namespace'], pod['name'], pod['configuration_digest'], pod['role_labels'],
                amount.cpu_millicores, amount.memory_bytes)

    def _observe_absent_batch(self, reader, selected, roster, *, deadline):
        """Prove first registration without reading any per-UE protocol state."""
        from backend.onprem.domain.evidence.registration import (
            RegistrationBatchEvidence,
            RegistrationPopulationState,
        )
        from backend.onprem.domain.evidence.registration import digest

        names = {name for name, _ in selected}
        supis = {supi for _, supi in selected}
        expected_names = {name for name, _ in roster}
        expected_supis = {supi for _, supi in roster}

        def capture_pods(*, closing=False):
            pods = reader.transport.pods(deadline=deadline)
            if names.intersection(pods):
                raise EvidenceUnavailable('Cold registration target is already deployed')
            if any(name not in expected_names and pod.get('metadata', {}).get('annotations', {}).get(
                    'cityverse.io/ue-lifecycle-owner') == 'resident-population' for name, pod in pods.items()):
                if closing:
                    raise EvidenceUnavailable('Resident roster changed during cold registration capture')
                raise EvidenceConflict('Resident Pod is outside the commissioned roster')
            return (reader.transport.membership(pods),
                    {target.logical_id: reader.transport.identity(pods.get(target.pod_name, {}), target)
                     for target in reader.config.targets})

        membership, identities = capture_pods()
        receipts = []

        def capture(target):
            native, requested, received = reader.transport.read(
                target, deadline=deadline, membership=target.role != 'smf')
            identity = identities[target.logical_id]
            if target.role == 'smf':
                epoch, observed, projection = reader._smf(native)
                if any(row['Supi'] in supis for row in projection):
                    raise EvidenceUnavailable('Cold registration target has an SMF context')
                return (epoch, projection), (reader._source_receipt(
                    source=native['SchemaVersion'], target_id=target.logical_id, pod_identity=identity,
                    process_incarnation=epoch, observed_at=observed, received_at=received,
                    body_sha256=digest(native)),)
            projection, observed = reader._membership(target, native)
            members = set(projection['Members'])
            if members.intersection(supis) or not members <= expected_supis:
                raise EvidenceUnavailable('Cold registration membership differs')
            epoch = reader.transport.process(target, deadline=deadline)
            process_source = {'amf': 'free5gc-v4.2.2:registered-ue-context',
                              'gnb': 'free-ran-ue:api/gnb/info'}[target.role]
            return (epoch, projection), (
                reader._source_receipt(source=native['SchemaVersion'], target_id=target.logical_id,
                    pod_identity=identity, process_incarnation=native['BootEpoch'], observed_at=observed,
                    received_at=received, body_sha256=digest(native)),
                reader._source_receipt(source=process_source, target_id=target.logical_id,
                    pod_identity=identity, process_incarnation=epoch, observed_at=requested,
                    received_at=reader.clock(), body_sha256=digest(dict(process=epoch))))

        cuts = []
        for _ in range(2):
            results = reader._bounded_native_reads(reader.config.targets, capture, deadline)
            cuts.append(tuple(projection for projection, _ in results))
            for _, source_receipts in results:
                receipts.extend(source_receipts)
        if cuts[0] != cuts[1] or capture_pods(closing=True) != (membership, identities):
            raise EvidenceUnavailable('Cold registration sources changed during admission')
        reader.transport.budget(deadline)
        reference = digest([asdict(receipt) for receipt in receipts])
        states = tuple(RegistrationPopulationState(supi, 'absent',
            'sha256:' + digest(dict(frame=reference, supi=supi, state='absent')),
            connection_state='absent') for _, supi in selected)
        peer_members = [set(projection['Members']) for _, projection in cuts[1] if isinstance(projection, dict)]
        return RegistrationBatchEvidence(selected, states, (), tuple(receipts),
                                         frozenset(set.intersection(*peer_members)))

    def _open(self, ue_ids, *, deadline, with_capacity):
        from backend.onprem.runtime.ue.registration_evidence import RegistrationEvidenceReader
        driver = self._driver()
        record = self._resident_record()
        source = getattr(driver, 'city_ran_source', None)
        resolve = getattr(source, '_resolve', None)
        self._require(callable(resolve), 'Exact commissioned native registration owner resolver required', EvidenceIntegrityFault)
        capacity, native, node, hosts = None, None, None, None
        started = time.monotonic()
        durations = {}
        if with_capacity:
            from backend.onprem.domain.intents.allocation_ports import DeploymentCapacityReceipt
            capture = getattr(self.base.capacity_reader, 'registration_batch_capture', None)
            self._require(callable(capture), 'Current resident batch capacity capture is unavailable', EvidenceUnavailable)
            capacity, native = capture(deadline_at=self._deadline_at(deadline))
            self._require(type(capacity) is DeploymentCapacityReceipt, 'Typed resident batch capacity required', EvidenceIntegrityFault)
            nodes = [n for n in native['nodes'] if (n['name'], n['uid']) == (capacity.node_name, capacity.node_uid)]
            self._require(len(nodes) == 1 and bool(nodes[0]['boot_id']), 'Resident batch physical host unavailable', EvidenceUnavailable)
            node = deepcopy(nodes[0])
            hosts = {p['uid']: self._host_pod_facts(p) for p in native['hostPods'][capacity.backing_id]}
        durations['capacity'] = time.monotonic() - started
        started = time.monotonic()
        config, owner_fence = resolve(deadline, native_receipt=native)
        reader = RegistrationEvidenceReader(driver, config, registration_profile=self.commission.registration)
        durations['source'] = time.monotonic() - started
        started = time.monotonic()
        roster = {b.ue_id: (self._target_manifest(b.ue_id, record)[0]['metadata']['name'], b.supi)
                  for b in self.commission.bindings}
        self._require(bool(ue_ids) and len(set(ue_ids)) == len(ue_ids) and set(ue_ids) <= roster.keys(),
                      'Resident batch target set differs from commissioned roster')
        durations['roster'] = time.monotonic() - started
        started = time.monotonic()
        selected = tuple(roster[u] for u in ue_ids)
        frame = None
        cold = (with_capacity and config.membership_census
                and {name for name, _ in selected}.isdisjoint(p['name'] for p in native['pods']))
        if cold:
            try:
                frame = self._observe_absent_batch(reader, selected, tuple(roster.values()), deadline=deadline)
            except (EvidenceUnavailable, ValueError):
                pass  # Falls back to the full reconciliation observation.
        if frame is None:
            frame = reader.observe_registration_batch(selected, roster=tuple(roster.values()), deadline=deadline)
        durations['registration'] = time.monotonic() - started
        if with_capacity:
            logging.getLogger(__name__).warning('Resident batch admission observation seconds=%s', durations)
        if with_capacity:
            pods_by_name = {pod['name']: pod for pod in native['pods']}
            repository = self.context.city_allocation_repository
            for ue_id, (name, supi) in roster.items():
                pod = pods_by_name.get(name)
                if pod is None or supi in frame.registered_supis:
                    continue
                # The durable pending counter already charges exact
                # unrelated in-flight batch claims.
                claim_id = pod['role_labels'].get('cityverse.io/deployment-claim')
                claim = repository.deployment_claim(claim_id) if claim_id else None
                self._require(ue_id not in ue_ids and claim is not None,
                              'Existing resident registration may still occupy a pending slot', EvidenceUnavailable)
                self._require(claim['owner_kind'] == 'bootstrap'
                              and claim['operation_id'] == self.commission.digest + ':ue:' + ue_id
                              and claim['payload'].get('registration_batch_id')
                              and claim['payload']['request']['node_uid'] == capacity.node_uid,
                              'Existing resident dispatch belongs to a different owner or host')
                self._require(claim['status'] in {'dispatch_unknown', 'committed'},
                              'Existing resident dispatch is not ready', EvidenceUnavailable)
                if claim['status'] == 'committed':
                    self._require(claim['payload'].get('pod_uid') == pod['uid'],
                                  'Unrelated resident incarnation changed', EvidenceUnavailable)
                else:
                    current = self.base._command(['get', 'Pod', name, '-o', 'json'],
                                                 deadline_at=self._deadline_at(deadline))
                    self._require(current.get('metadata', {}).get('uid') == pod['uid']
                        and self.base.matches_native(claim['payload']['request']['manifest'], current),
                        'Unrelated resident manifest or incarnation changed', EvidenceUnavailable)
        source_fence = self._source_fence(frame)
        owners = json.loads(owner_fence)
        self._require(all(type(row) is list and len(row) == 6 for row in owners)
                      and {row[0] for row in owners} == {t.logical_id for t in config.targets},
                      'Resident batch native source owners are not all ready', EvidenceUnavailable)
        for logical, claim, _, _, _, pod in owners:
            self._require(claim['status'] == 'committed' and any(
                identity[0] == pod['uid'] for _, logical_id, identity, _ in source_fence if logical_id == logical),
                'Resident batch native source changed after opening owner census', EvidenceUnavailable)
        self._require(self._revisions(self._resident_record()) == self._revisions(record),
                      'Resident population mutated during batch preparation', EvidenceUnavailable)
        pod_watch = None
        if with_capacity:
            versions = [row['resourceVersion'] for row in native.get('sources', ())
                if row.get('scope') == 'namespacePods' and row.get('complete') is True
                and row.get('phase') in {'closing', 'watch-fence'} and row.get('resourceVersion')]
            pod_watch = ResidentBatchPodWatch(driver, (name for name, _ in roster.values()),
                                               version=versions[-1] if versions else None)
        host_watch = ResidentBatchHostWatch(driver, node['name']) if with_capacity else None
        binding = ResidentBatchNativeBinding(reader, tuple(roster.items()), self._revisions(record),
            source_fence, node, hosts, pod_watch, host_watch)
        return binding, self._project(ue_ids, roster, frame), capacity, record

    def _project(self, ue_ids, roster, frame):
        states = {row.supi: row for row in frame.states}
        registered = {row.proof.supi: row for row in frame.evidence}
        result = {}
        for ue_id in ue_ids:
            name, supi = roster[ue_id]
            row = states[supi]
            if row.state == 'registered':
                proof = registered.get(supi)
                self._require(proof is not None and proof.pod_identity[:2] == (name, row.pod_uid)
                              and proof.native_snapshot['sliceAuthorizationVerified'] is True,
                              'Exact native resident registration and NSSAI proof required', EvidenceUnavailable)
            result[ue_id] = dict(state=row.state, pod_uid=row.pod_uid, evidence_ref=row.evidence_ref)
        return result

    def prepare(self, ue_ids, *, deadline):
        from backend.onprem.domain.intents.allocation_ports import CurrentRegistrationBatchAdmission
        active = self._active_admission.get()
        self._require(active is not None and active[1] == get_ident(),
                      'Current registration batch writer scope required')
        binding, states, capacity, record = self._open(ue_ids, deadline=deadline, with_capacity=True)
        started = time.monotonic()
        targets, images = [], set()
        repository = self.context.city_allocation_repository
        for ue_id in ue_ids:
            manifest, digest = self._target_manifest(ue_id, record)
            meta = manifest['metadata']
            claim_id = meta['labels']['cityverse.io/deployment-claim']
            spec, cpu, memory = self.base._envelope(manifest)
            self._require(meta['namespace'] == self.commission.namespace and manifest['kind'] == 'Pod'
                and (spec.get('nodeName') == capacity.node_name or (spec.get('nodeName') is None
                    and bool(binding.node['labels'].get('kubernetes.io/hostname'))
                    and spec.get('nodeSelector', {}).get('kubernetes.io/hostname') ==
                        binding.node['labels'].get('kubernetes.io/hostname'))),
                'Resident batch manifest differs from commissioned host placement', EvidenceIntegrityFault)
            target = dict(ue_id=ue_id, claim_id=claim_id,
                operation_id=self.commission.digest + ':ue:' + ue_id,
                target_key='/'.join((self.commission.context,self.commission.namespace,'Pod',meta['name'])),
                cpu_millicores=cpu, memory_bytes=memory, request_digest='sha256:' + digest, manifest=manifest)
            state = states[ue_id]
            prior = repository.deployment_claim(claim_id)
            if prior is not None:
                self._require(prior['payload']['request']['request_digest'] == target['request_digest'],
                              'Resident batch manifest differs from persisted request')
            if state['state'] == 'registered':
                self._require(prior is not None and prior['status'] == 'committed'
                              and prior['payload'].get('pod_uid') == state['pod_uid'],
                              'Registered resident reuse lacks exact committed Pod claim', EvidenceUnavailable)
                target.update(verified_pod_uid=state['pod_uid'], evidence_ref=state['evidence_ref'])
            else:
                self._require(state['state'] == 'absent' and prior is None,
                              'Resident target needs reconciliation before new registration', EvidenceUnavailable)
                images.update(c['image'] for c in spec['containers'] + spec.get('initContainers', []))
            targets.append(target)
        for image in sorted(images):
            self._verify_image(image)
        logging.getLogger(__name__).warning('Resident batch admission manifest seconds=%.3f',
                                         time.monotonic() - started)
        self._require(self._revisions(self._resident_record()) == binding.population_revisions,
                      'Resident population mutated during batch preparation', EvidenceUnavailable)
        def require_admission_scope():
            self._require(self._active_admission.get() is active and active[1] == get_ident(),
                          'Current registration batch writer scope changed', EvidenceUnavailable)
            self._deadline_at(deadline)
        admission = CurrentRegistrationBatchAdmission(capacity, self.commission.digest,
            tuple(sorted(ue_ids)), require_admission_scope)
        return dict(targets=targets, capacity=capacity, binding=binding, admission=admission,
                    node_hostname=binding.node['labels'].get('kubernetes.io/hostname'))

    def _require_current_source_processes(self, binding, sources_by_id, *, deadline):
        reader = binding.reader
        process_sources = {'amf': 'free5gc-v4.2.2:registered-ue-context',
                           'gnb': 'free-ran-ue:api/gnb/info'}
        membership_sources = {'amf': 'cityverse.amf-membership/v1',
                              'gnb': 'cityverse.ran-membership/v1'}

        def read_identity(fence):
            source, logical, _, expected = fence
            target = sources_by_id[logical]
            if target.role in process_sources and source == process_sources[target.role]:
                current = reader.transport.process(target, deadline=deadline)
            elif target.role in membership_sources and source == membership_sources[target.role]:
                value, _, _ = reader.transport.read(target, deadline=deadline, membership=True)
                # Read the exact source epoch. Other group members can be in
                # flight here, so this is not a complete membership claim.
                self._require(type(value) is dict and value.get('SchemaVersion') == source,
                              'Resident batch native membership source changed', EvidenceUnavailable)
                current = value.get('BootEpoch')
            elif target.role == 'smf' and source == 'cityverse.smf-oam/v2:all-contexts':
                value, _, _ = reader.transport.read(target, deadline=deadline)
                current, _, _ = reader._smf(value)
            else:
                raise EvidenceIntegrityFault('Resident batch native process source unrecognized')
            self._require(current == expected, 'Resident batch native process incarnation changed', EvidenceUnavailable)

        if binding.source_fence:
            reader._bounded_native_reads(binding.source_fence, read_identity, deadline)

    @staticmethod
    def _scheduler_bound(binding, manifest):
        spec = manifest['spec'] if manifest is not None else {}
        hostname = binding.node['labels'].get('kubernetes.io/hostname')
        return (bool(hostname) and manifest is not None and not spec.get('nodeName')
                and spec.get('schedulerName', 'default-scheduler') == 'default-scheduler'
                and spec.get('nodeSelector', {}).get('kubernetes.io/hostname') == hostname)

    def require_current(self, binding, *, deadline, operation_id=None, absent_name=None, manifest=None,
                        prepared=False):
        from backend.onprem.runtime.resources.native_city_census import _census_list, _census_node, _census_pod
        from backend.onprem.domain.evidence.registration import registration_source_identity
        from urllib.parse import urlencode
        self._require(type(binding) is ResidentBatchNativeBinding and binding.node is not None
                      and self._revisions(self._resident_record()) == binding.population_revisions,
                      'Resident batch population or physical basis changed', EvidenceUnavailable)
        deadline_at = self._deadline_at(deadline)
        route = '/api/v1/pods?' + urlencode({'fieldSelector': 'spec.nodeName=' + binding.node['name']})
        queries = [['get', 'node', binding.node['name'], '-o', 'json']]
        if absent_name is not None:
            queries.append(['get', 'Pod', absent_name, '--ignore-not-found', '-o', 'json'])
        sources_by_id = {target.logical_id: target for target in binding.reader.config.targets}
        scheduler_bound = self._scheduler_bound(binding, manifest)

        def read_host_list(cutoff=deadline):
            return self.base._command(['get', '--raw', route], deadline_at=self._deadline_at(cutoff))

        def observe_host():
            if not scheduler_bound or binding.host_watch is None:
                return read_host_list()
            return binding.host_watch.read_published(deadline=deadline)

        # Host reads and source incarnation reads use the same deadline. Both
        # must finish successfully before the guarded dispatch can enter.
        if scheduler_bound and binding.host_watch is not None and not prepared:
            binding.host_watch.start(read_host_list, deadline=deadline)
        source_read = None
        if prepared:
            self._require(scheduler_bound and binding.host_watch is not None, 'Batch host observation is required', EvidenceUnavailable)
            node = binding.node
            raw = binding.host_watch.read_published(deadline=deadline, wait=False)
            if prepared == raw['metadata']['resourceVersion']:
                return prepared
        else:
            with ThreadPoolExecutor(max_workers=len(queries) + 2) as pool:
                host_reads = [pool.submit(self.base._command, args, deadline_at=deadline_at) for args in queries]
                host_pods = pool.submit(observe_host)
                if binding.source_fence and not scheduler_bound:
                    source_read = pool.submit(self._require_current_source_processes, binding, sources_by_id,
                                              deadline=deadline)
                observed = tuple(read.result() for read in host_reads)
            raw = host_pods.result()
            node = _census_node(observed[0])
            if absent_name is not None:
                self._require(not observed[1], 'Resident batch Pod already exists')
        keys = ('uid', 'name', 'boot_id', 'unschedulable', 'allocatable', 'labels', 'taints')
        self._require(all(node[k] == binding.node[k] for k in keys)
                      and any(c['type'] == 'Ready' and c['status'] == 'True' for c in node['conditions']),
                      'Resident batch physical node changed', EvidenceUnavailable)
        current = _census_list(raw, 'Pod', lambda p: _census_pod(p, node_name=node['name']))
        actual = {p['uid']: self._host_pod_facts(p) for p in current['items']}
        self._require(all(actual.get(uid) == facts for uid, facts in binding.host_pods.items()),
                      'Resident batch original host workload changed', EvidenceUnavailable)
        extras = set(actual) - set(binding.host_pods)
        self._require(raw.get('kind') == 'PodList', 'Exact Kubernetes host Pod list required', EvidenceUnavailable)
        names = {p['metadata']['uid']: dict(apiVersion='v1', kind='Pod') | p for p in raw['items']}
        if extras:
            self._require(operation_id is not None, 'Resident batch host workload changed before admission', EvidenceUnavailable)
            repository = self.context.city_allocation_repository
            for uid in extras:
                pod = names[uid]
                claim_id = pod['metadata'].get('labels', {}).get('cityverse.io/deployment-claim')
                claim = repository.deployment_claim(claim_id) if claim_id else None
                self._require(claim is not None and claim['status'] in {'dispatch_unknown','committed'}
                    and claim['owner_kind'] == 'bootstrap'
                    and claim['owner_ref'] == self.commission.digest
                    and claim['payload'].get('registration_batch_id')
                    and claim['payload']['request']['node_uid'] == node['uid']
                    and self.base.matches_native(claim['payload']['request']['manifest'], pod),
                    'Unreserved workload appeared during resident batch', EvidenceUnavailable)
        for _, logical, identity, _ in binding.source_fence:
            self._require(registration_source_identity(names.get(identity[0], {}), sources_by_id[logical],
                          namespace=self.commission.namespace) == identity,
                          'Resident batch native source incarnation changed', EvidenceUnavailable)
        if source_read is not None:
            source_read.result()
        self._require(self._revisions(self._resident_record()) == binding.population_revisions,
                      'Resident batch population changed during dispatch verification', EvidenceUnavailable)
        self._deadline_at(deadline)
        return current['resource_version']

    def prepare_dispatch(self, operation_id, ue_id, binding, *, deadline):
        selected = self.context.city_allocation_repository.registration_batch_operation(operation_id, ue_id)
        self._require(selected['status'] == 'held', 'Resident dispatch preparation requires a held target')
        claim = selected['claim']
        target, manifest = self.claim_identity(claim)
        self._require(target == ue_id, 'Resident dispatch preparation target changed')
        if not self._scheduler_bound(binding, manifest) or binding.host_watch is None:
            return None
        version = self.require_current(binding, deadline=deadline, operation_id=operation_id,
                                       absent_name=manifest['metadata']['name'], manifest=manifest)
        return (operation_id, ue_id, claim['id'], claim['payload']['request']['request_digest'], id(binding), version)

    @staticmethod
    def close_observation(binding):
        if binding is not None and binding.host_watch is not None:
            binding.host_watch.close()

    def resume_dispatch(self, operation_id, ue_ids, *, deadline):
        binding, states, capacity, _ = self._open(ue_ids, deadline=deadline, with_capacity=True)
        rows = self.context.city_allocation_repository.registration_batch_operations(operation_id)
        held = {row['ue_id']: row['claim'] for row in rows if row['status'] == 'held'}
        self._require(set(ue_ids) == held.keys(), 'Resident batch held targets changed during recovery', EvidenceUnavailable)
        for ue_id, claim in held.items():
            target, _ = self.claim_identity(claim)
            self._require(target == ue_id and claim['payload']['request']['node_uid'] == capacity.node_uid
                          and states[ue_id]['state'] == 'absent',
                          'Resident batch resumed target absence or host unavailable', EvidenceUnavailable)
        return binding

    def dispatch(self, operation_id, ue_id, claim, *, deadline, binding, prepared=None, on_dispatch_entered=None):
        self._require(type(binding) is ResidentBatchNativeBinding, 'Current resident batch binding required')
        target, manifest = self.claim_identity(claim)
        self._require(target == ue_id and claim['status'] == 'dispatch_unknown'
                      and claim['payload']['registration_batch_id'] == operation_id,
                      'Resident batch dispatch reservation differs')
        driver = self._driver()
        body = json.dumps(manifest, sort_keys=True, separators=(',', ':'), allow_nan=False)
        mutation = driver._prepare_mutation(KubeadmMutationKind.POD_CREATE,
            dict(bootstrapCommissionDigest=self.commission.digest, registrationBatchId=operation_id,
                 claimRevision=claim['revision'], operationId=claim['operation_id'], ueId=ue_id, manifest=manifest),
            ['kubectl','--context',self.commission.context,'--namespace',self.commission.namespace,
             'create','-f','-','-o','json'], input_text=body)
        if prepared is not None:
            self._require(type(prepared) is tuple and len(prepared) == 6
                          and prepared[:5] == (operation_id, ue_id, claim['id'],
                          claim['payload']['request']['request_digest'], id(binding))
                          and type(prepared[5]) is str and bool(prepared[5]),
                          'Resident dispatch preparation identity changed')
        token = self.active_batch.set((operation_id, ue_id, claim, binding, deadline,
                                       prepared[5] if prepared is not None else False))
        transport_started = None
        try:
            timeout = min(deadline - time.monotonic(), self.commission.registration.control_timeout_ms / 1000)
            self._require(timeout > 0, 'Resident batch dispatch deadline expired', EvidenceUnavailable)
            logger = logging.getLogger(__name__)
            started = time.monotonic()

            def on_fence_entered():
                logger.info('Resident batch native writer wait seconds=%.3f', time.monotonic() - started)

            def on_enter():
                nonlocal transport_started
                self._deadline_at(deadline)
                if on_dispatch_entered is not None:
                    on_dispatch_entered()
                transport_started = time.monotonic()
            while True:
                try:
                    driver._kubectl_result(driver._dispatch_prepared(mutation,
                        on_enter=on_enter, on_fence_entered=on_fence_entered, input=body, text=True,
                        capture_output=True, timeout=timeout, check=False))
                    break
                except NativeDispatchNotSent as error:
                    # The exact typed receipt proves no transport entry. An
                    # interrupted transport must still go through readback.
                    if (prepared is None or not error.matches(mutation) or str(error) not in {
                        'Batch host observation is unavailable',
                        'Host admission rejected native dispatch before process entry',
                    }):
                        raise
                    cutoff = deadline - time.monotonic()
                    if cutoff <= .05:
                        raise
                    try:
                        time.sleep(.05)
                        binding.host_watch.read_published(deadline=deadline)
                    except (EvidenceUnavailable, OSError):
                        raise error
                    timeout = min(deadline - time.monotonic(), self.commission.registration.control_timeout_ms / 1000)
                    if timeout <= 0:
                        raise
        except NativeDispatchNotSent as error:
            if error.matches(mutation):
                self.context.city_allocation_repository.defer_registration_batch_dispatch(
                    operation_id, ue_id, expected_revision=claim['revision'], not_sent=error)
            raise
        finally:
            if transport_started is not None:
                logger.info('Resident batch Kubernetes CREATE seconds=%.3f',
                            time.monotonic() - transport_started)
            self.active_batch.reset(token)

    def readback(self, operation_id, ue_id, *, deadline):
        row = self.context.city_allocation_repository.registration_batch_operation(operation_id, ue_id)['claim']
        self._require(row is not None and row['status'] in {'dispatch_unknown','committed'},
                      'Resident batch has no sent Pod to read back')
        return self.base.readback(row['id'], deadline_at=self._deadline_at(deadline))

    def wait_for_pods(self, operation_id, ue_ids, *, deadline, binding=None):
        if (time.monotonic() >= deadline or type(binding) is not ResidentBatchNativeBinding
                or binding.pod_watch is None):
            return frozenset()
        rows = self.context.city_allocation_repository.registration_batch_operations(operation_id, ue_ids=ue_ids)
        selected = set(ue_ids)
        targets = {}
        for row in rows:
            if row['ue_id'] not in selected or row['status'] not in {'pending', 'dispatch_unknown'}:
                continue
            claim = row['claim']
            target, manifest = self.claim_identity(claim)
            if (target != row['ue_id'] or claim['payload'].get('registration_batch_id') != operation_id
                    or manifest['metadata']['namespace'] != self.commission.namespace):
                raise EvidenceConflict('Resident Pod watch claim changed')
            request = claim['payload']['request']
            targets[target] = (manifest['metadata']['name'], claim['id'], request['node_name'],
                               claim['payload'].get('pod_uid'))
        # The hint must leave most of the registration budget for direct readback.
        return binding.pod_watch.ready(targets, deadline=min(deadline, time.monotonic() + 2.5))

    def observe(self, ue_ids, *, deadline, binding=None, checkpoints=None):
        from backend.onprem.domain.evidence.registration import RegistrationEvidenceUnavailable
        if binding is None:
            _, states, _, _ = self._open(ue_ids, deadline=deadline, with_capacity=False)
            return states
        self._require(type(binding) is ResidentBatchNativeBinding
                      and self._revisions(self._resident_record()) == binding.population_revisions,
                      'Resident batch population changed during verification', EvidenceUnavailable)
        roster = dict(binding.roster)
        checkpoint_args = {'checkpoints': {roster[ue_id][1]: evidence for ue_id, evidence in checkpoints.items()
                                          if ue_id in ue_ids}} if checkpoints else {}
        try:
            frame = binding.reader.observe_registration_batch(tuple(roster[u] for u in ue_ids),
                roster=tuple(roster.values()), deadline=deadline, **checkpoint_args)
        except RegistrationEvidenceUnavailable as error:
            if error.reason not in {
                'native_pod_identity_malformed', 'native_pod_or_container_restarted',
                'native_process_restarted', 'native_source_changed_at_closing_fence',
                'smf_process_restarted_during_census', 'incomplete_commissioned_smf_membership',
                'native_membership_or_projection_changed', 'atomic_registration_membership_changed',
            }:
                raise
        else:
            if self._source_fence(frame) == binding.source_fence:
                self._require(self._revisions(self._resident_record()) == binding.population_revisions,
                              'Resident batch population changed during verification', EvidenceUnavailable)
                return self._project(ue_ids, roster, frame)
        # Resolve commissioned owners again and take an entirely new bracketed
        # frame. A dispatch-era registration ref cannot prove the new epoch.
        rebound, states, _, _ = self._open(ue_ids, deadline=deadline, with_capacity=False)
        self._require(rebound.roster == binding.roster
                      and rebound.population_revisions == binding.population_revisions,
                      'Resident batch population changed while rebinding registration sources', EvidenceUnavailable)
        return states

    def observe_native(self, operation_id, ue_ids, *, deadline, binding):
        from backend.onprem.runtime.ue.registration_evidence import RegistrationEvidenceReader
        rows = self.context.city_allocation_repository.registration_batch_operations(operation_id, ue_ids=ue_ids)
        selected = {row['ue_id']: row['claim'] for row in rows
                    if row['ue_id'] in ue_ids and row['status'] == 'pending'}
        if binding is None:
            driver = self._driver()
            config, _ = driver.city_ran_source._resolve(deadline)
            reader = RegistrationEvidenceReader(driver, config, registration_profile=self.commission.registration)
            roster = {row.ue_id: (None, row.supi) for row in self.commission.bindings}
        else:
            reader, roster = binding.reader, dict(binding.roster)
        targets = {}
        for ue_id, claim in selected.items():
            target, manifest = self.claim_identity(claim)
            self._require(target == ue_id and claim['status'] == 'committed',
                          'Native registration target differs from the committed Pod')
            name = manifest['metadata']['name']
            targets[name] = (ue_id, roster[ue_id][1], claim['payload']['pod_uid'])
        if not targets:
            return {}
        observed = reader.observe_native_registration_batch(
            tuple((name, supi, uid) for name, (_, supi, uid) in targets.items()), deadline=deadline)
        return {targets[name][0]: row for name, row in observed.items()}
