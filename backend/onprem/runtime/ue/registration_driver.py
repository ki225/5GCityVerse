"""Dispatch fenced registration operations through the resident driver."""
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from dataclasses import asdict, replace
import json
import re
import subprocess

from backend.onprem.core.native_dispatch import KubeadmMutationKind
from backend.onprem.runtime.ue.kubernetes import KubeadmReadKind
from backend.onprem.domain.evidence.registration import BINARY, SOCKET, AuthorizedService, native_snapshot
from backend.onprem.domain.evidence.registration import pod_container_identity


class RegistrationTransport:
    def __init__(self, driver, profile):
        self.driver, self.profile = driver, profile

    def expected_image(self, pod, supi):
        resolve = getattr(self.driver, 'resident_image_reader', None)
        return (resolve(pod, supi) if callable(resolve) else None) or self.profile.image

    def identity(self, pod, supi, *, expected_name):
        try:
            meta = pod['metadata']
            annotations = meta['annotations']
            uid, container_id, image_id, restarts, started = pod_container_identity(pod,
                namespace=self.driver.namespace, name=expected_name, container='ue',
                image=self.expected_image(pod, supi))
            specs = [s for s in pod['spec']['containers'] if s.get('name') == 'ue']
            valid = (re.fullmatch(r'cv-ue-g[1-9][0-9]*-[0-9]+', meta['name'])
                     and annotations['cityverse.io/ue-lifecycle-owner'] == 'resident-population'
                     and annotations['cityverse.io/registration-profile-sha256'] == self.profile.digest
                     and json.loads(annotations['cityverse.io/supis']) == [supi]
                     and specs[0]['command'] == self.profile.command() and not specs[0].get('args')
                     and restarts == 0)
            if not valid:
                raise ValueError('Identity mismatch')
            return (meta['name'], uid, container_id, restarts, image_id, started)
        except (KeyError, TypeError, ValueError):
            raise EvidenceUnavailable('Resident UE Pod/process identity unavailable') from None

    def command(self, name, operation):
        return ['kubectl', '--context', self.driver.context, '--namespace', self.driver.namespace,
                'exec', '-i', name, '-c', 'ue', '--', BINARY, 'ue-control', operation,
                '--socket', SOCKET, '--timeout-ms', str(self.profile.control_timeout_ms)]

    def status(self, name, supi):
        services = self.profile.services(supi)
        before = self.identity(self.driver.read_pod(name), supi, expected_name=name)
        result = self.driver.read_runner(KubeadmReadKind.NATIVE_PROBE)(self.command(name, 'status'),
            input=None, text=True, capture_output=True, timeout=self.profile.control_timeout_ms / 1000, check=False)
        if result.returncode:
            raise EvidenceUnavailable('Native UE status unavailable')
        snapshot = native_snapshot(result.stdout, supi=supi, services=services)
        if before != self.identity(self.driver.read_pod(name), supi, expected_name=name):
            raise EvidenceUnavailable('Resident UE changed during observation')
        return snapshot, before

    def activate(self, name, supi, *, incarnation, operation_id, expected_revision, service,
                 city_scope=None, expected_pdu_session_id=None, commission_digest=None):
        if city_scope is not None and (not isinstance(commission_digest, str)
                or not re.fullmatch(r'[0-9a-f]{64}', commission_digest)):
            raise EvidenceIntegrityFault('Exact city activation commission pin required')
        if (type(service) is not AuthorizedService or service not in self.profile.services(supi)
                or not isinstance(operation_id, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._:-]{0,127}', operation_id)
                or type(expected_revision) is not int or expected_revision < 1):
            raise EvidenceConflict('Exact authorized activation request required')
        snapshot, identity = self.status(name, supi)
        if snapshot['incarnation'] != incarnation:
            raise EvidenceConflict('Foreign process incarnation')
        if city_scope is not None:
            if type(expected_pdu_session_id) is not int or not 1 <= expected_pdu_session_id <= 15:
                raise EvidenceConflict('Exact PDU reservation identity required')
            if snapshot.get('nextPduSessionId') is None:
                raise EvidenceUnavailable('Next native PDU session identity unavailable')
            if snapshot['nextPduSessionId'] != expected_pdu_session_id:
                raise EvidenceConflict('Native PDU reservation identity changed')
        if snapshot['operationId']:
            if snapshot['operationId'] == operation_id and all(snapshot[k] == v for k, v in asdict(service).items()):
                return snapshot  # read-only replay, including unknown; never resend NAS
            raise EvidenceConflict('Single-session operation conflict; reconciliation required')
        if snapshot['revision'] != expected_revision:
            raise EvidenceConflict('Activation expected revision differs')
        if snapshot['registrationState'] != 'registered' or snapshot['sessionState'] != 'absent':
            raise EvidenceUnavailable('Registration not ready')
        request = dict(supi=supi, incarnation=incarnation, operationId=operation_id,
                       expectedRevision=expected_revision, **asdict(service),
                       timeoutMilliseconds=self.profile.activation_timeout_ms)
        if 'nextPduSessionId' in snapshot:
            request['expectedPduSessionId'] = snapshot['nextPduSessionId']
        if city_scope is not None and (type(city_scope) is not dict or set(city_scope) != {
                'scenarioRunId', 'demandId', 'generation', 'ueId'}
                or type(city_scope['generation']) is not int or city_scope['generation'] < 1
                or any(type(city_scope[k]) is not str or not city_scope[k]
                       for k in ('scenarioRunId', 'demandId', 'ueId'))):
            raise EvidenceConflict('Exact city activation scope required')
        if self.driver._final_mutation_guard is None:
            raise EvidenceIntegrityFault('Commissioned final mutation guard required')
        try:
            target = (
                {'podIdentity': identity, 'supi': supi, 'incarnation': incarnation,
                 'operationId': operation_id, 'expectedRevision': expected_revision,
                 'registrationProfileSha256': self.profile.digest,
                 **({'cityScenario': dict(city_scope), 'generation': city_scope['generation'],
                     'bootstrapCommissionDigest': commission_digest}
                    if city_scope is not None else {})})
            wire = json.dumps(request, sort_keys=True, separators=(',', ':'))
            mutation = self.driver._prepare_mutation(KubeadmMutationKind.UE_SESSION_ACTIVATE,
                target, self.command(name, 'activate'), input_text=wire)
            if city_scope is not None:
                mutation = replace(mutation, request_id=operation_id)
            result = self.driver._write_runner(mutation, input=wire,
                text=True, capture_output=True, timeout=self.profile.control_timeout_ms / 1000, check=False)
        except (subprocess.TimeoutExpired, OSError):
            raise EvidenceUnavailable('Activation outcome unknown; read-only reconcile required') from None
        if identity != self.identity(self.driver.read_pod(name), supi, expected_name=name):
            raise EvidenceUnavailable('Process changed during activation; reconciliation required')
        # Error responses still contain useful native unknown/pending proof.
        after = native_snapshot(result.stdout, supi=supi, services=self.profile.services(supi))
        if after['operationId'] and (after['operationId'] != operation_id
                or any(after[k] != v for k, v in asdict(service).items())):
            raise EvidenceConflict('Native activation belongs to a different request')
        if (after['incarnation'] != incarnation or after['operationId'] != operation_id
                or after['revision'] <= expected_revision):
            raise EvidenceUnavailable('Activation not established; reconcile native state')
        self._reconcile_latency(name, supi)
        return after

    def _reconcile_latency(self, name, supi):
        """Reconcile the activated path or clear previously owned rules when disabled."""
        commission = getattr(self.driver, 'latency_commission', None)
        if commission is None:
            return
        from backend.onprem.runtime.ue.latency_model import load_latency_model
        try:
            _, segmented = load_latency_model(commission.compiled)
        except ValueError as error:
            self.driver.activation_latency_results[supi] = dict(applied=False, reason=str(error)[:200])
            return
        if segmented:  # latencyModel.enabled: access/backhaul/tier segments on UE, gNB and UPF Pods
            from backend.onprem.runtime.ue.latency_reconcile import reconcile_after_activation
            self.driver.activation_latency_results[supi] = reconcile_after_activation(self.driver, commission, name, supi)
            return
        from backend.onprem.runtime.ue.latency_reconcile import clear_after_activation
        self.driver.activation_latency_results.pop(supi, None)
        clear_after_activation(self.driver, commission)

from backend.onprem.runtime.ue.free_ran import FreeRanKubeadmDriver
from backend.onprem.core.native_dispatch import KubeadmMutation
from backend.onprem.domain.evidence.registration import RegistrationOnlyProfile


class ResidentFreeRanKubeadmDriver(FreeRanKubeadmDriver):
    startup_mode = 'registration-only-v1'

    def __init__(self, *args, registration_profile, artifact_admission, resident_pod_profile=None, **kwargs):
        if type(registration_profile) is not RegistrationOnlyProfile or not callable(artifact_admission):
            raise ValueError('Trusted registration profile and artifact admission required')
        if kwargs.get('final_mutation_guard') is None:
            raise ValueError('Resident native mutations require a final guard')
        if kwargs.get('device_profile') is not None:
            raise ValueError('Legacy device compiler cannot commission resident mode')
        if kwargs.get('image', registration_profile.image) != registration_profile.image or kwargs.get('batch_size', 1) != 1:
            raise ValueError('One resident UE per immutable native process required')
        # The injected verifier must independently inspect pinned OCI/build
        # artifacts. A user-provided testsPassed/capability string is not proof.
        if artifact_admission(registration_profile.image) is not None:
            raise ValueError('Artifact admission must raise on failure, not return assertions')
        kwargs.update(image=registration_profile.image, batch_size=1)
        self.registration_profile = registration_profile
        self.resident_pod_profile = resident_pod_profile
        if resident_pod_profile is not None:
            from backend.onprem.domain.city.profiles import ResidentPodProfile
            if type(resident_pod_profile) is not ResidentPodProfile or kwargs.get('traffic_enabled', False):
                raise ValueError('Typed idle resident manager profile required; legacy traffic prohibited')
            if artifact_admission(resident_pod_profile.traffic_manager_image) is not None:
                raise ValueError('Traffic manager artifact admission must raise on failure')
            if kwargs.get('resource_profile') is not None:
                raise ValueError('Resident budget cannot borrow a legacy resource profile')
            kwargs['use_environment_resources'] = False
        super().__init__(*args, **kwargs)
        self.registration_control = RegistrationTransport(self, registration_profile)

    def _write_runner(self, kind, *args, **kwargs):
        actual = kind.kind if type(kind) is KubeadmMutation else kind
        # NETWORK_LATENCY is a tc replace executed inside a Pod's own network namespace: it never creates,
        # replaces or stops a Pod/process. The exact-target final guard (latency_reconcile.exact_target) still
        # verifies every such mutation, so only the reviewed tc argv for commissioned Pods can pass.
        if actual not in {KubeadmMutationKind.POD_CREATE, KubeadmMutationKind.POD_DELETE,
                          KubeadmMutationKind.UE_SESSION_ACTIVATE, KubeadmMutationKind.NETWORK_LATENCY}:
            raise EvidenceConflict('Resident process lifecycle is not owned by scenario cleanup')
        return super()._write_runner(kind, *args, **kwargs)

    @property
    def resource_policy_digest(self):
        if self.resident_pod_profile is not None:
            from backend.onprem.core.struct_digest import digest
            return digest(self.resident_pod_profile)
        return super().resource_policy_digest

    def _write_kubectl(self, kind, target, *args, **kwargs):
        if kind != KubeadmMutationKind.POD_CREATE:
            raise EvidenceConflict('Resident replacement or retirement requires separate population authority')
        return super()._write_kubectl(kind, target, *args, **kwargs)

    def retire_owned_pod(self, *args, **kwargs):
        raise EvidenceConflict('Scenario cannot stop or deregister resident UE')

    def population_deregister(self, *args, **kwargs):
        raise EvidenceIntegrityFault('Resident population retirement adapter not commissioned')

    def pod_manifest(self, generation, index, shard):
        if 'device' in shard or len(shard.get('supis', [])) != 1 or shard.get('lifecycleOwner') != 'resident-population':
            raise EvidenceIntegrityFault('Explicit single-UE resident population allocation required')
        services = self.registration_profile.services(shard['supis'][0])
        manifest = super().pod_manifest(generation, index, shard)
        spec = manifest['spec']
        annotations = manifest['metadata']['annotations']
        annotations.update({'cityverse.io/ue-lifecycle-owner': 'resident-population',
                            'cityverse.io/ue-startup-mode': self.startup_mode,
                            'cityverse.io/registration-profile-sha256': self.registration_profile.digest})
        ue = next(c for c in spec['containers'] if c['name'] == 'ue')
        ue['command'] = self.registration_profile.command()
        ue.pop('args', None)
        ue['volumeMounts'].append({'name': 'ue-control', 'mountPath': '/run/fru-control'})
        spec['volumes'].append({'name': 'ue-control', 'emptyDir': {'medium': 'Memory'}})
        init = next(c for c in spec['initContainers'] if c['name'] == 'config')
        init['volumeMounts'].append({'name': 'ue-control', 'mountPath': '/run/fru-control'})
        init['env'].append({'name': 'AUTHORIZED_SERVICES', 'value': json.dumps([asdict(s) for s in services])})
        # ue-managed consumes the name verbatim. Each single-UE Pod owns its
        # own netns, so index zero is the exact interface used by the traffic manager.
        init['command'][2] += "\nconfig['ue']['ueTunnelDevice'] = 'ueTun0'\nconfig['ue']['authorizedServices'] = json.loads(os.environ['AUTHORIZED_SERVICES'])\nos.chmod('/run/fru-control', 0o700)\nwith open('/run/fru/ue.json', 'w') as out: json.dump(config, out)\n"
        spec['terminationGracePeriodSeconds'] = max(spec['terminationGracePeriodSeconds'],
            (self.registration_profile.control_timeout_ms + self.registration_profile.stop_timeout_ms + 999) // 1000)
        if self.resident_pod_profile is not None:
            from backend.onprem.runtime.traffic.pod import manager_container
            profile = self.resident_pod_profile
            if [c['name'] for c in spec['containers']] != ['ue'] or [c['name'] for c in spec['initContainers']] != ['config']:
                raise EvidenceIntegrityFault('Resident manifest container census differs from budget')
            traffic = dict(name='traffic', securityContext=dict(allowPrivilegeEscalation=False,
                readOnlyRootFilesystem=True, capabilities=dict(drop=['ALL'], add=['NET_RAW'])),
                volumeMounts=[dict(name='traffic-tmp', mountPath='/tmp')])
            manager_container(traffic, image=profile.traffic_manager_image)
            if traffic.get('command') != ['/usr/local/bin/cityverse-traffic-manager']:
                raise EvidenceIntegrityFault('Pinned idle traffic manager required; legacy traffic image rejected')
            spec['containers'].append(traffic)
            spec['volumes'].append(dict(name='traffic-tmp', emptyDir={}))
            for container in spec['containers'] + spec['initContainers']:
                budget = getattr(profile, container['name'])
                container['resources'] = dict(requests=dict(cpu=f'{budget.requests.cpu_millicores}m',
                    memory=str(budget.requests.memory_bytes)), limits=dict(memory=str(budget.memory_limit_bytes)))
        return manifest

    def registration_state(self, name, supi, *, corroboration, now):
        from backend.onprem.domain.evidence.registration import RegistrationCorroboration
        if type(corroboration) is not RegistrationCorroboration:
            raise EvidenceUnavailable('Independent AMF/RAN/core-census proof required')
        snapshot, identity = self.registration_control.status(name, supi)
        return dict(native=snapshot, podIdentity=identity, **corroboration.readiness(snapshot, now=now))


def read_census_after_delete(read_census, commission, cutoff, post_delete):
    """One read; only right after a delete (the kubelet may still be dropping the
    sandbox) a second read with the same deadline and no native send."""
    from backend.onprem.runtime.sources.observation_scope import retry_unsettled_capture
    return retry_unsettled_capture(lambda: read_census(commission, deadline=cutoff), attempts=2,
                                   deadline=cutoff, when=lambda: post_delete)

from copy import deepcopy
from datetime import datetime, timezone
import hashlib


def bootstrap_registration_manifest(manifest, operation_id):
    """Deterministic physical ownership, before the parent journal is written."""
    result = deepcopy(manifest)
    identifier = 'bootstrap-ue-' + hashlib.sha256(operation_id.encode()).hexdigest()[:40]
    labels = result['metadata'].setdefault('labels', {})
    ownership = {'cityverse.io/deployment-claim': identifier, 'cityverse.io/deployment-owner': 'bootstrap'}
    if any(key in labels and labels[key] != value for key, value in ownership.items()):
        raise EvidenceConflict('Bootstrap UE physical ownership conflicts')
    labels.update(ownership)
    digest = hashlib.sha256(json.dumps(result, sort_keys=True, separators=(',', ':'),
                                      allow_nan=False).encode()).hexdigest()
    return result, digest


class ResidentBootstrapDispatcher:
    """Executor's concrete native port: retain the resident driver's last guard."""
    def __init__(self, driver, commission, target, receipt, manifest, generation):
        self.driver, self.commission, self.target = driver, commission, target
        self.receipt, self.manifest, self.generation = deepcopy(receipt), deepcopy(manifest), generation

    def create(self, manifest, *, deadline_at):
        if manifest != self.manifest:
            raise EvidenceConflict('Admitted resident native bytes changed')
        timeout = min((deadline_at - datetime.now(timezone.utc)).total_seconds(),
                      self.commission.registration.control_timeout_ms / 1000)
        if timeout <= 0:
            raise EvidenceUnavailable('Resident dispatch deadline expired')
        body = json.dumps(manifest, sort_keys=True, separators=(',', ':'), allow_nan=False)
        mutation = self.driver._prepare_mutation(KubeadmMutationKind.POD_CREATE,
            dict(bootstrapCommissionDigest=self.commission.digest, operationId=self.receipt['operationId'],
                 bootstrapAttempt=self.receipt['attempt'], generation=self.generation,
                 ueId=self.target, manifest=manifest),
            ['kubectl', '--context', self.driver.context, '--namespace', self.driver.namespace,
             'create', '-f', '-', '-o', 'json'], input_text=body)
        result = self.driver._dispatch_prepared(mutation, input=body, text=True,
            capture_output=True, timeout=timeout, check=False)
        self.driver._kubectl_result(result)
