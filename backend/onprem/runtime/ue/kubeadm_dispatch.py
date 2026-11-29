"""Dispatch and reconcile native UE operations for the kubeadm driver."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from backend.onprem.core.native_dispatch import (
    KubeadmMutation,
    KubeadmMutationKind,
    NativeDispatchNotSent,
    _NOT_SENT_PROOF,
)
from backend.onprem.domain.intents.allocations import AllocationConflict
from uuid import uuid4
import hashlib
import inspect
import json
import re


class _KubeadmDispatchMixin:
    def _city_dispatch_claim(self, mutation):
        from backend.onprem.runtime.ue.reattach_managed import managed_dispatch
        if managed_dispatch(self, mutation):
            return None  # The durable managed handoff owns this dispatch.
        if self._city_native_dispatch is None or mutation.kind is KubeadmMutationKind.NETWORK_LATENCY:
            # tc replace is idempotent, owns no allocation state and is re-run on every activation.
            return None
        if mutation.kind is KubeadmMutationKind.GNB_CREATE:
            # The managed intent owns RAN deployment; its exact final guard and
            # host fence are independent of the resident UE startup dispatch ledger.
            return None
        authority, reader = self._city_native_dispatch
        snapshot = reader()
        if not isinstance(snapshot, dict) or snapshot.get('allocationMode') != 'continuous':
            return None
        if mutation.kind not in {KubeadmMutationKind.POD_APPLY, KubeadmMutationKind.POD_CREATE,
                                 KubeadmMutationKind.POD_DELETE, KubeadmMutationKind.UE_SESSION_ACTIVATE}:
            raise EvidenceIntegrityFault('City UE mutation lacks commissioned exact native readback')
        target = json.loads(mutation.target_json)
        if mutation.kind is KubeadmMutationKind.UE_SESSION_ACTIVATE:
            scope = target.get('cityScenario') or {}
            receipts = (snapshot.get('startupReceipt') or {}).get('demands', [])
            matches = [r for r in receipts if r.get('demandId') == scope.get('demandId')
                       and r.get('ueId') == scope.get('ueId')]
            if (snapshot.get('schemaVersion') != 'cityverse.city-scenario-runtime/v1'
                    or scope.get('scenarioRunId') != snapshot.get('roundId')
                    or scope.get('generation') != snapshot.get('generation') or len(matches) != 1
                    or (matches[0].get('activation') or {}).get('target') != target
                    or (matches[0].get('activation') or {}).get('request') != json.loads(mutation.input_text or '{}')):
                raise EvidenceConflict('City activation differs from durable demand authorization')
        generation = target.get('generation')
        if mutation.kind is KubeadmMutationKind.POD_DELETE:
            pod = target.get('pod') or {}
            label = pod.get('metadata', {}).get('labels', {}).get('cityverse.io/generation')
            generation = int(label) if isinstance(label, str) and label.isdigit() else None
        if generation != snapshot.get('generation'):
            raise EvidenceConflict('City UE generation changed before native dispatch')
        command_id = 'city-ue-' + mutation.request_sha256
        claim = authority.claim_city_native_dispatch(snapshot['roundId'], snapshot['allocationId'],
            snapshot['demandId'], generation, command_id, 'ue_' + mutation.kind.value,
            snapshot['sequence'])
        if claim.get('dispatch_permitted') is not True:
            raise EvidenceConflict('City UE native command is already in flight or terminal')
        return authority, command_id

    def _city_dispatch_readback(self, mutation, result):
        """Return a terminal ref only when the exact Pod UID was read independently."""
        target = json.loads(mutation.target_json)
        if mutation.kind is KubeadmMutationKind.UE_SESSION_ACTIVATE:
            control = getattr(self, 'registration_control', None)
            if control is None:
                return None
            native, identity = control.status(target['podIdentity'][0], target['supi'])
            request = json.loads(mutation.input_text or '{}')
            if (list(identity) != target['podIdentity'] or native['incarnation'] != target['incarnation']
                    or native['operationId'] != target['operationId']
                    or native['revision'] <= target['expectedRevision']
                    or native['sessionState'] != 'active'
                    or any(native[k] != request[k] for k in ('supi', 'dnn', 'sst', 'sd'))):
                return None
            # Local ACK does not certify the PDU path. It closes only this
            # exact dispatch; startup still requires independent SMF/PFCP facts.
            return 'city-pdu-native-readback-' + hashlib.sha256(json.dumps(
                {'target': target, 'native': native}, sort_keys=True).encode()).hexdigest()
        if mutation.kind in {KubeadmMutationKind.POD_APPLY, KubeadmMutationKind.POD_CREATE}:
            manifest = json.loads(mutation.input_text or '{}')
            name = manifest.get('metadata', {}).get('name')
            try:
                acknowledged = json.loads(result.stdout or '{}')
            except (ValueError, TypeError):
                return None
            uid = acknowledged.get('metadata', {}).get('uid')
            if not name or not uid or acknowledged.get('metadata', {}).get('name') != name:
                return None
            fresh = self.read_pod(name)
            meta = fresh.get('metadata', {})
            if meta.get('uid') != uid or meta.get('name') != name or meta.get('namespace') != self.namespace:
                return None
            identity = {'kind': mutation.kind.value, 'name': name, 'uid': uid,
                        'generation': target['generation'], 'body': mutation.body_sha256}
        else:
            meta = target.get('pod', {}).get('metadata', {})
            name, uid = meta.get('name'), meta.get('uid')
            if not name or not uid or getattr(result, 'returncode', 1) != 0:
                return None
            observed = self._read_kubectl('get', 'pod', name, '--ignore-not-found', '-o', 'json')
            if observed and observed.get('metadata', {}).get('uid') == uid:
                return None
            identity = {'kind': mutation.kind.value, 'name': name, 'uid': uid,
                        'generation': target.get('generation'), 'body': mutation.body_sha256}
        return 'city-ue-native-readback-' + hashlib.sha256(
            json.dumps(identity, sort_keys=True, separators=(',', ':')).encode()).hexdigest()

    @property
    def runner(self):
        # Capture the transport so an existing bounded wrapper can safely wrap
        # this port before binding. Captured ports still consult the live guard.
        transport = self._transport_runner
        def unclassified(*args, **kwargs):
            if (self._final_mutation_guard is not None or self._city_native_dispatch is not None) and self._dispatch_port.get() is None:
                raise EvidenceIntegrityFault('Unclassified Kubernetes dispatch forbidden during owned recovery')
            return transport(*args, **kwargs)
        return unclassified

    @runner.setter
    def runner(self, transport):
        if not callable(transport) or self._final_mutation_guard is not None or self._city_native_dispatch is not None:
            raise ValueError('Kubernetes transport must be configured before final guard binding')
        self._transport_runner = transport

    def _prepare_mutation(self, kind, target, argv, *, input_text=None):
        if type(kind) is not KubeadmMutationKind or type(target) is not dict or not target:
            raise EvidenceIntegrityFault('Typed exact Kubernetes mutation target required')
        if not isinstance(argv, (list, tuple)) or not all(type(a) is str for a in argv):
            raise EvidenceIntegrityFault('Prepared Kubernetes argv required')
        if input_text is not None and type(input_text) is not str:
            raise EvidenceIntegrityFault('Prepared Kubernetes body must be text')
        return KubeadmMutation(kind, self.context, self.namespace,
            json.dumps(target, sort_keys=True, separators=(',', ':'), allow_nan=False),
            tuple(argv), input_text, str(uuid4()))

    @staticmethod
    def _reject_before_entry(mutation, error, fallback, *, use_reason=True):
        reason = str(error) if use_reason else fallback
        if not re.fullmatch(r'[A-Za-z0-9_ ]{1,120}', reason):
            reason = fallback
        proof = NativeDispatchNotSent(mutation, _proof=_NOT_SENT_PROOF, reason=reason)
        if isinstance(error, AllocationConflict):
            raise EvidenceConflict(str(error)) from proof
        if isinstance(error, (EvidenceConflict, EvidenceIntegrityFault)):
            raise error from proof
        raise proof from None

    def _write_runner(self, kind, target=None, argv=None, *, on_enter=None, on_fence_entered=None, **kwargs):
        mutation=kind if type(kind) is KubeadmMutation else self._prepare_mutation(kind,target,argv,input_text=kwargs.get('input'))
        from backend.onprem.storage.core.host_admission import host_native_fence
        import sys
        try:
            scope = host_native_fence(self.context, self.namespace,
                commission_digest=json.loads(mutation.target_json).get('bootstrapCommissionDigest'))
            scope.__enter__()
        except Exception as error:
            self._reject_before_entry(mutation, error, 'Host admission rejected native dispatch before process entry',
                                      use_reason=False)
        try:
            if on_fence_entered is not None:
                on_fence_entered()
            return self._write_runner_unfenced(mutation, on_enter=on_enter, **kwargs)
        finally:
            scope.__exit__(*sys.exc_info())

    def _write_runner_unfenced(self, mutation, *, on_enter=None, **kwargs):
        if type(mutation) is not KubeadmMutation or kwargs.get('input')!=mutation.input_text:
            raise EvidenceConflict('Prepared Kubernetes dispatch bytes changed')
        if self._final_mutation_guard is not None:
            try:
                checked = self._final_mutation_guard(mutation)
                if checked is not None:
                    if inspect.iscoroutine(checked):checked.close()
                    raise EvidenceIntegrityFault('Final Kubernetes guard must complete synchronously')
            except Exception as error:
                self._reject_before_entry(mutation, error, 'Native dispatch rejected before process entry')
        try:
            city_claim = self._city_dispatch_claim(mutation)
        except Exception as error:
            self._reject_before_entry(mutation, error, 'City native dispatch rejected before process entry')
        token = self._dispatch_port.set(mutation)
        try:
            if on_enter is not None:on_enter()
            result = self.runner(list(mutation.argv), **kwargs)
            if city_claim is not None:
                try:
                    readback = self._city_dispatch_readback(mutation, result)
                except Exception:
                    readback = None
                if readback is not None:
                    city_claim[0].finish_city_native_dispatch(city_claim[1], readback)
            return result
        finally:
            self._dispatch_port.reset(token)

    def _dispatch_prepared(self, mutation, *, on_enter=None, on_fence_entered=None, **kwargs):
        return self._write_runner(mutation, on_enter=on_enter, on_fence_entered=on_fence_entered, **kwargs)

    @staticmethod
    def _kubectl_result(result, *, max_response_bytes=None):
        if result.returncode:
            raise EvidenceUnavailable('Explicit-target Kubernetes operation failed')
        if max_response_bytes is not None:
            if type(max_response_bytes) is not int or max_response_bytes <= 0:
                raise ValueError('Positive Kubernetes response byte limit required')
            # Bound the original wire representation before parsing. Re-encoding
            # parsed JSON loses whitespace and duplicate object members.
            if (not isinstance(result.stdout, str)
                    or len(result.stdout.encode('utf-8')) > max_response_bytes):
                raise ValueError('Kubernetes response exceeds explicit byte limit')
        return json.loads(result.stdout) if result.stdout.strip() else {}

    def _complete_list_route(self, args):
        if '--chunk-size=0' not in args:
            raise ValueError('Explicit complete list required')
        if '--chunk-size=0' in args:
            # kubectl's generic List printer drops the collection resourceVersion.
            # Complete-census reads need the original API list envelope, including
            # continuation/remainingItemCount, not a reconstructed item list.
            routes = {'nodes': '/api/v1/nodes', 'pods': '/api/v1', 'services': '/api/v1', 'configmaps': '/api/v1',
                      'deployments': '/apis/apps/v1', 'statefulsets': '/apis/apps/v1',
                      'replicasets': '/apis/apps/v1', 'daemonsets': '/apis/apps/v1',
                      'jobs': '/apis/batch/v1', 'cronjobs': '/apis/batch/v1'}
            if len(args) < 5 or args[0] != 'get' or args[1] not in routes or args[-2:] != ('-o', 'json'):
                raise ValueError('Unsupported complete Kubernetes list read')
            resource = args[1]
            flags = list(args[2:-2])
            flags.remove('--chunk-size=0')
            all_namespaces = '--all-namespaces' in flags
            if all_namespaces: flags.remove('--all-namespaces')
            query = {'limit': '0'}
            if flags[:1] == ['--field-selector'] and len(flags) == 2:
                node_selector = resource == 'pods' and re.fullmatch(r'spec.nodeName=[a-z0-9][a-z0-9.-]*', flags[1])
                name_selector = (not all_namespaces and resource in ('pods','services')
                    and re.fullmatch(r'metadata\.name=[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?', flags[1]))
                if not (node_selector or name_selector):
                    raise ValueError('Unsupported complete Kubernetes list selector')
                query['fieldSelector'] = flags[1]
                flags = []
            if flags or (all_namespaces and resource != 'pods'):
                raise ValueError('Unsupported complete Kubernetes list scope')
            route = routes[resource]
            if resource != 'nodes':
                route += ('' if all_namespaces else '/namespaces/' + self.namespace) + '/' + resource
            return route, query

    def _write_kubectl(self, kind, target, *args, body=None):
        if self._final_mutation_guard is None and self._city_native_dispatch is None:
            return self.kubectl(*args, body=body)
        command = ['kubectl', '--context', self.context, '--namespace', self.namespace, *args]
        prepared = json.dumps(body) if body is not None else None
        return self._kubectl_result(self._write_runner(kind, target, command,
            input=prepared, text=True, capture_output=True, timeout=30, check=False))

    def kubectl(self, *args: str, body=None):
        command = ["kubectl", "--context", self.context, "--namespace", self.namespace, *args]
        result = self.runner(command, input=json.dumps(body) if body is not None else None,
                             text=True, capture_output=True, timeout=30, check=False)
        if result.returncode:
            # Do not leak command output (which can include Secret/config data).
            raise EvidenceUnavailable("Explicit-target Kubernetes operation failed")
        return json.loads(result.stdout) if result.stdout.strip() else {}

from backend.onprem.core.time_codec import EVIDENCE_WINDOW, UE_UPF_WINDOW, age_fresh, is_fresh
import shlex
import time


class _KubeadmReconciliationMixin:
    def read_pods(self):
        reader = getattr(self, '_metadata_pod_reader', None)
        if reader is None:
            return self._read_kubectl('get', 'pods', '-o', 'json')
        return reader.pods(deadline=time.monotonic() + 5)

    def read_pod(self, name):
        reader = getattr(self, '_metadata_pod_reader', None)
        if reader is None:
            return self._read_kubectl('get', 'pod', name, '-o', 'json')
        return reader.pod(name, deadline=time.monotonic() + 5)

    def _gnb_identity(self, pod: dict, name: str):
        meta = pod.get('metadata', {})
        pod_name, uid = meta.get('name'), meta.get('uid')
        container_name = 'gnb-' + name
        specs = [c for c in pod.get('spec', {}).get('containers', []) if c.get('name') == container_name]
        statuses = [c for c in pod.get('status', {}).get('containerStatuses', []) if c.get('name') == container_name]
        if (not isinstance(pod_name, str) or not pod_name.startswith(container_name + '-')
                or meta.get('namespace') != self.namespace or not isinstance(uid, str) or not uid
                or meta.get('deletionTimestamp') or pod.get('status', {}).get('phase') != 'Running'
                or len(specs) != 1 or len(statuses) != 1
                or type(statuses[0].get('restartCount')) is not int
                or statuses[0]['restartCount'] < 0
                or not re.fullmatch(r'[^:]+://\S+', statuses[0].get('containerID', ''))):
            raise EvidenceUnavailable('gNB context observation unavailable')
        return {'pod': pod_name, 'uid': uid, 'container': container_name,
                'containerID': statuses[0]['containerID'],
                'restartCount': statuses[0]['restartCount']}

    def _check_gnb_identity(self, name: str, expected: dict):
        fresh = self.read_pod(expected['pod'])
        current = self._gnb_identity(fresh, name)
        if current != expected:
            raise EvidenceUnavailable('gNB context observation unavailable')
        return current

    def retirement_required(self, generation):
        pods = self._reconcile_metadata().get('items', [])
        if not sum(generation['desired'].values()):
            # A zero intent needs release-only evidence while old Pods remain.
            # Once they are gone, resume full RAN observation so first-run
            # bootstrap can verify gNB association before creating a new UE.
            return bool(pods)
        return any(pod['metadata']['labels'].get('cityverse.io/generation') != str(generation['generation']) for pod in pods)

    def _spatial_device_gnb_gate(self, record, evidence):
        """Validate the selected vendor's commissioned native gNB incarnation."""
        from backend.onprem.domain.intents.device_contracts import DEVICE_SPATIAL_FIELDS
        from backend.onprem.runtime.ue.devices import validate_device_spatial_context
        if self.device_profile is None:
            raise EvidenceIntegrityFault('Spatial device requires commissioned native driver profile')
        context = validate_device_spatial_context({k:record[k] for k in DEVICE_SPATIAL_FIELDS if k in record}, self.device_profile)
        if self.device_profile.driver == 'free-ran-ue':
            from backend.onprem.runtime.sources.ran import commissioned_readouts
            access = context['spatialAccess']
            native = commissioned_readouts(self)
            candidates = [r for r in native.values() if r['gnbId']==access['gnbId']
                and r['cellId']==access['cellId'] and r['endpoint']==access['endpoint']
                and record['slice'] in r['serviceIds']]
            if len(candidates) != 1:
                raise EvidenceConflict('Spatial FreeRAN device gNB is not commissioned for slice')
            gate = native.get(access['gnbId'], {})
            if (gate.get('source') != 'commissioned-native-ngap/v1'
                    or gate.get('available') is not True or gate.get('ngapAssociated') is not True
                    or gate.get('podUid') != access['gnbPodUid'] or gate.get('endpoint') != access['endpoint']
                    or gate.get('basis') != 'reciprocal-n2-sctp'):
                raise EvidenceConflict('Spatial FreeRAN native gNB differs from commissioned UID pin')
            return gate
        gate = evidence.get('gnb', {}).get(record['slice'], {})
        if context and (gate.get('source') != 'native-ngap-sctp/v2' or gate.get('available') is not True
                or gate.get('gnbSearchEndpoint') != self.device_profile.gnb_search_endpoint
                or gate.get('podUid') != context['spatialAccess']['gnbPodUid']
                or gate.get('sourceRevision') != self.device_profile.source_revision
                or gate.get('imageDigest') != self.device_profile.image_digest
                or not gate.get('processEpoch') or not gate.get('n3NetworkPolicy')):
            raise EvidenceConflict('Spatial device native gNB differs from commissioned profile or UID pin')
        return gate

    def reconcile(self, generation: dict, evidence: dict):
        from backend.onprem.core.time_codec import seconds
        from backend.onprem.domain.city.population import shards
        now = time.time()
        if evidence.get("generation") != generation["generation"] or not is_fresh(seconds(evidence.get("observedAt")), now, EVIDENCE_WINDOW):
            raise EvidenceUnavailable("Fresh generation evidence is required before Kubernetes mutations")
        for name in ("ue", "amf", "smf", "upf"):
            source = evidence.get("sources", {}).get(name, {})
            # UPF and UE probe evidence is sampled on separate VMs. Match the
            # collector's bounded five-second cross-host skew allowance;
            # AMF/SMF receipt timestamps originate on this host.
            window = UE_UPF_WINDOW if name in {"ue", "upf"} else EVIDENCE_WINDOW
            if source.get("available") is not True or not age_fresh(now - seconds(source.get("observedAt")), window):
                raise EvidenceUnavailable(f"{name} source is required before Kubernetes mutations")
        # An explicit namespace opt-in requires proof of the dedicated kubeadm namespace.
        namespace = self._reconcile_metadata(namespace=True)
        if namespace.get("metadata", {}).get("labels", {}).get("cityverse.io/platform") != "kubeadm":
            raise EvidenceUnavailable("Namespace has not passed kubeadm platform preflight")
        pods = self._reconcile_metadata().get("items", [])
        for pod in pods:
            label = pod.get('metadata', {}).get('labels', {}).get('cityverse.io/generation', '')
            if not isinstance(label, str) or not label.isdigit():
                raise EvidenceIntegrityFault('Managed UE Pod generation is malformed')
            if int(label) > generation['generation']:
                raise EvidenceConflict('Managed UE Pod generation is newer than current intent')
        old = [pod for pod in pods if int(pod['metadata']['labels']['cityverse.io/generation']) < generation['generation']]
        if old:
            if len(old) != len(pods):
                raise EvidenceIntegrityFault('Old and current UE Pod allocations coexist; retirement ownership is ambiguous')
            self._retire_cohort(old, evidence, maximum_generation=generation['generation'] - 1)
            return  # Do not reassign any SUPI before old contexts disappear.
        current_pods = {pod["metadata"]["name"]: pod for pod in pods}
        # Collector must scope rows to this runtime, including residual older UEs.
        for row in evidence.get("ues", []):
            if row.get("generation") != generation["generation"]:
                raise EvidenceUnavailable("Waiting for previous generation registration/session/tunnel release")
        if not sum(generation['desired'].values()):
            return  # Zero has no new launch; subscriber/gNB preflight is irrelevant to release.
        if evidence.get("subscriberPool", {}).get("verifiedCount") != 1000 or evidence["subscriberPool"].get("credentialsMatched") is not True:
            raise EvidenceUnavailable("Subscriber pool has not been verified")
        typed = any('device' in row for row in generation['allocation'])
        launch_limit = 1
        if typed:
            if len(generation['allocation']) > 100 or any('device' not in row for row in generation['allocation']):
                raise EvidenceIntegrityFault('Typed launch requires a complete bounded 100-device allocation')
            if any(row.get('runtimePolicyDigest') != self.runtime_policy_digest for row in generation['allocation']):
                raise EvidenceConflict('Typed launch runtime policy differs from the original held reservation')
            pending = sum(pod.get('metadata', {}).get('deletionTimestamp') is not None
                          or not any(c.get('type') == 'Ready' and c.get('status') == 'True'
                                     for c in pod.get('status', {}).get('conditions', ())) for pod in pods)
            launch_limit = min(self.typed_launch_burst, self.typed_launch_max_pending - pending)
            if launch_limit <= 0:
                return
        launched = 0
        previous_launch = self.last_launch
        for index, shard in enumerate(shards(generation["allocation"], self.batch_size)):
            index = shard.get('podIndex', index)
            pod_name = f"cv-ue-g{generation['generation']}-{index}"
            if pod_name in current_pods:
                continue
            if shard.get('spatialAccess') and 'device' in shard:
                gate = self._spatial_device_gnb_gate(shard, evidence)
            elif shard.get('spatialAccess'):
                from backend.onprem.runtime.sources.ran import commissioned_readouts
                access = shard['spatialAccess']
                rows = commissioned_readouts(self)
                gate = rows.get(access['gnbId'], {})
                if (gate.get('endpoint') != access['endpoint'] or gate.get('cellId') != access['cellId']
                        or not access.get('gnbPodUid') or gate.get('podUid') != access['gnbPodUid']):
                    raise EvidenceConflict('Commissioned launch gNB binding changed')
            else:
                gate = evidence.get("gnb", {}).get(shard["slice"], {})
            # A spatial native read occurs after entry. Compare its timestamp
            # with the current clock, never the pre-read timestamp (which can
            # make a valid newly observed gNB appear to be future-dated).
            now = time.time()
            if (not is_fresh(seconds(evidence.get('observedAt')), now, EVIDENCE_WINDOW)
                    or any(not age_fresh(
                        now - seconds(evidence['sources'][name]['observedAt']),
                        UE_UPF_WINDOW if name in {'ue', 'upf'} else EVIDENCE_WINDOW)
                        for name in ('ue', 'amf', 'smf', 'upf'))):
                raise EvidenceUnavailable('Native source evidence expired during launch preparation')
            if gate.get("ngapAssociated") is not True or not is_fresh(seconds(gate.get("observedAt")), now, EVIDENCE_WINDOW):
                raise EvidenceUnavailable("gNB NGAP association is not verified")
            if not launched and now - previous_launch < self.batch_interval:
                return
            self._write_kubectl(KubeadmMutationKind.POD_APPLY, {"generation": generation["generation"], "allocation": generation["allocation"], "pod_name": pod_name},
                "apply", "-f", "-", "-o", "json", body=self.pod_manifest(generation["generation"], index, shard))
            self.last_launch = now
            launched += 1
            if launched >= launch_limit:
                return  # Every Pod still has its own guarded apply and immutable manifest.

    def population_create(self, generation, record, evidence):
        """One journalled device create. Caller never replays this dispatch."""
        from backend.onprem.core.time_codec import seconds
        from backend.onprem.domain.city.population import shards
        now=time.time()
        if self.device_profile is None or evidence.get('generation')!=generation or not is_fresh(seconds(evidence.get('observedAt')), now, EVIDENCE_WINDOW):
            raise EvidenceUnavailable('Population create requires current device evidence')
        for name in ('ue','amf','smf','upf'):
            source=evidence.get('sources',{}).get(name,{})
            if source.get('available') is not True or not is_fresh(seconds(source.get('observedAt')), now, EVIDENCE_WINDOW):
                raise EvidenceUnavailable('Population create native gate unavailable')
        namespace=self._reconcile_metadata(namespace=True)
        if namespace.get('metadata',{}).get('labels',{}).get('cityverse.io/platform')!='kubeadm':
            raise EvidenceUnavailable('Population namespace preflight missing')
        if evidence.get('subscriberPool',{}).get('verifiedCount')!=1000 or evidence['subscriberPool'].get('credentialsMatched') is not True:
            raise EvidenceIntegrityFault('Population subscriber pool not commissioned')
        gate=(self._spatial_device_gnb_gate(record,evidence) if record.get('spatialAccess')
              else evidence.get('gnb',{}).get(record['slice'],{}))
        if gate.get('ngapAssociated') is not True or not is_fresh(seconds(gate.get('observedAt')), now, EVIDENCE_WINDOW):
            raise EvidenceUnavailable('Population access gNB not associated')
        unit=shards([record],self.batch_size)[0]
        self._write_kubectl(KubeadmMutationKind.POD_CREATE, {'generation':generation,'record':record},
            'create','-f','-','-o','json',body=self.pod_manifest(generation,record['podIndex'],unit))

    def population_deregister(self,pod,supi):
        """Dispatch NAS disable-5g once, never infer release from its ACK."""
        meta=pod['metadata']
        current=self.read_pod(meta['name'])
        if (not meta.get('uid') or current['metadata'].get('uid')!=meta['uid']
                or json.loads(current['metadata'].get('annotations',{}).get('cityverse.io/supis','[]'))!=[supi]
                or current['metadata'].get('labels',{}).get('cityverse.io/managed-by')!='onprem-ue-controller'):
            raise EvidenceConflict('Population deregistration Pod identity changed')
        result=self._write_runner(KubeadmMutationKind.NAS_DEREGISTER, {'pod':current,'supis':[supi]}, ['kubectl','--context',self.context,'--namespace',self.namespace,'exec',meta['name'],
            '-c','ue','--','/ueransim/nr-cli',supi,'--exec','deregister disable-5g'],text=True,capture_output=True,timeout=12,check=False)
        if result.returncode or result.stdout.strip()!='De-registration procedure triggered':
            raise EvidenceUnavailable('Population deregistration acknowledgement unavailable')

    @staticmethod
    def ue_quiescent(state):
        return state.get('mm-state') == 'MM-NULL' or (state.get('mm-state') == 'MM-DEREGISTERED/NO-SUPI'
            and state.get('sim-inserted') is False and state.get('has-emergency') is False)

    @staticmethod
    def _nas_script(supis, command):
        lines=['set -eu']
        for index,supi in enumerate(supis):
            lines.append(f"(value=$(/ueransim/nr-cli {shlex.quote(supi)} --exec '{command}'); printf '%s\\t%s\\n' {shlex.quote(supi)} \"$(printf '%s' \"$value\" | base64 | tr -d '\\n')\") &")
            if (index+1)%32==0:lines.append('wait')
        lines.append('wait')
        return '\n'.join(lines)
