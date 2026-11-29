"""Pinned FreeRAN Kubernetes launch and owned native mutation adapter."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault
from backend.onprem.runtime.resources.ue_requests import apply_ue_requests
from backend.onprem.runtime.ue.kubernetes import KubeadmDriver
import json
import os
import re
import shlex
import time


UE_IMAGE = "docker.io/cityverse/free-ran-ue@sha256:3c4c87eefbfc3db4baef90394c621f192a61d2b345987a3f46f1fc16247614ba"


INIT_IMAGE = "python:3.11-slim@sha256:e41613d42d4891e4930f79523f93f81bbc7632584ec65e36ab055f41a800b41e"


CONFIG_INIT = r'''import json, os, socket
groups = json.load(open('/credentials/groups.json'))
credential = groups[int(os.environ['GROUP'])]
config = {
 'ue': {
  'ranControlPlaneIp': socket.gethostbyname(os.environ['GNB_HOST']),
  'ranDataPlaneIp': socket.gethostbyname(os.environ['GNB_HOST']),
  'ranControlPlanePort': 31413, 'ranDataPlanePort': 31414,
  'plmnId': {'mcc': '208', 'mnc': '93'}, 'msin': os.environ['MSIN'],
  'authenticationSubscription': {
   'encPermanentKey': credential['key'], 'encOpcKey': credential['opc'],
   'authenticationManagementField': '8000', 'sequenceNumber': '000000000000'},
  'integrityAlgorithm': {'nia0': False, 'nia1': False, 'nia2': True, 'nia3': False},
  'cipheringAlgorithm': {'nea0': True, 'nea1': False, 'nea2': False, 'nea3': False},
  'pduSession': {'dnn': 'internet', 'snssai': {'sst': os.environ['SST'], 'sd': os.environ['SD']}},
  'accessType': '3GPP_ACCESS', 'nrdc': {'enable': False},
  'ueTunnelDevice': 'ueTun', 'ignoreSetupTunnel': False},
 'logger': {'level': 'info'}}
with open('/run/fru/ue.json', 'w') as out: json.dump(config, out)
os.chmod('/run/fru/ue.json', 0o600)
'''


def pod_manifest(generation: int, index: int, shard: dict, namespace: str,
                 *, gnb_host: str | None = None, image: str = UE_IMAGE,
                 init_image: str = INIT_IMAGE) -> dict:
    """Build one fixed-count, sequential-start UE Pod from an owned shard."""
    from backend.onprem.core.settings import SLICES
    name = shard.get("slice")
    supis = shard.get("supis")
    group = shard.get("credentialGroup")
    if (name not in SLICES or type(generation) is not int or generation <= 0
            or type(index) is not int or index < 0
            or type(group) is not int or not 0 <= group <= 3
            or not isinstance(supis, list) or not 1 <= len(supis) <= 250
            or any(not isinstance(supi, str) or not re.fullmatch(r"imsi-[0-9]{15}", supi)
                   for supi in supis)
            or len(set(supis)) != len(supis)
            or any(int(supi[5:]) != int(supis[0][5:]) + offset for offset, supi in enumerate(supis))
            or any((int(supi[5:]) - 208930100000001) // 250 != group for supi in supis)
            or not re.fullmatch(r"[a-z0-9][a-z0-9-]*", namespace)
            or not re.fullmatch(r"[a-z0-9][a-z0-9.-]*", gnb_host or "gnb-" + name)
            or any(not re.fullmatch(r"[^@]+@sha256:[0-9a-f]{64}", ref)
                   for ref in (image, init_image))):
        raise ValueError("Invalid owned free-ran-ue shard or immutable image")
    pod_name = f"cv-ue-g{generation}-{index}"
    env = {"GROUP": group, "SST": SLICES[name]["sst"], "SD": SLICES[name]["sd"],
           "MSIN": supis[0][5:][5:], "GNB_HOST": gnb_host or "gnb-" + name}
    return {"apiVersion": "v1", "kind": "Pod", "metadata": {
        "name": pod_name, "namespace": namespace,
        "labels": {"cityverse.io/managed-by": "onprem-ue-controller",
                   "cityverse.io/generation": str(generation), "cityverse.io/slice": name},
        "annotations": {"cityverse.io/supis": json.dumps(supis)}},
        "spec": {"restartPolicy": "Never", "terminationGracePeriodSeconds": 180,
                 "automountServiceAccountToken": False,
                 "nodeSelector": {"cityverse.io/role": "ran"},
                 "initContainers": [{"name": "config", "image": init_image,
                                     "command": ["python", "-c", CONFIG_INIT],
                                     "env": [{"name": key, "value": str(value)} for key, value in env.items()],
                                     "volumeMounts": [
                                         {"name": "credentials", "mountPath": "/credentials", "readOnly": True},
                                         {"name": "config", "mountPath": "/run/fru"}]}],
                 "containers": [{"name": "ue", "image": image,
                                 "command": ["/bin/sh", "-c"],
                                 "args": [f"exec ./free-ran-ue ue -c /run/fru/ue.json -n {len(supis)} -p 1"],
                                 "securityContext": {"privileged": True},
                                 "resources": {"requests": {"cpu": "100m", "memory": "128Mi"},
                                               "limits": {"memory": "384Mi"}},
                                 "volumeMounts": [{"name": "config", "mountPath": "/run/fru", "readOnly": True},
                                                  {"name": "tun", "mountPath": "/dev/net/tun"}]}],
                 "volumes": [{"name": "credentials", "secret": {"secretName": "cityverse-ue-credentials", "defaultMode": 256}},
                             {"name": "config", "emptyDir": {"medium": "Memory"}},
                             {"name": "tun", "hostPath": {"path": "/dev/net/tun", "type": "CharDevice"}}]}}


class FreeRanKubeadmDriver(KubeadmDriver):
    _STOP_PROCESS_READ = ("readlink /proc/1/exe; awk '{print $22}' /proc/1/stat; "
        "cat /proc/sys/kernel/random/boot_id; awk '/^SigCgt:/ {print $2}' /proc/1/status; "
        "tr '\\000' '\\n' </proc/1/cmdline; cat /proc/1/cgroup")

    def unestablished_process(self, pod):
        """Read only PID1 in the exact owned UE container, never a NAS ACK."""
        from backend.onprem.core.errors import EvidenceUnavailable
        from backend.onprem.runtime.ue.kubernetes import KubeadmReadKind
        meta = pod['metadata']
        result = self.read_runner(KubeadmReadKind.PROCESS)([
            'kubectl', '--context', self.context, '--namespace', self.namespace,
            'exec', meta['name'], '-c', 'ue', '--', 'sh', '-ec', self._STOP_PROCESS_READ],
            text=True, capture_output=True, timeout=8, check=False)
        lines = result.stdout.strip().splitlines()
        uid = meta['uid']
        if (result.returncode or len(lines) < 13 or lines[0] != '/free-ran-ue/free-ran-ue'
                or not lines[1].isdigit() or int(lines[1]) <= 0
                or not re.fullmatch(r'[0-9a-f-]{36}', lines[2])
                or not re.fullmatch(r'[0-9a-fA-F]{16}', lines[3])
                or not int(lines[3], 16) & (1 << 14)
                or lines[4:12] != ['./free-ran-ue', 'ue', '-c', '/run/fru/ue.json', '-n', '1', '-p', '1']
                or not any(uid in line or uid.replace('-', '_') in line for line in lines[12:])):
            raise EvidenceUnavailable('Exact FreeRAN PID1/TERM handler/Pod cgroup unavailable')
        return {'readback': '\n'.join(lines), 'pod_uid': uid}

    def signal_unestablished_process(self, pod, process, *, deadline=None):
        """One journal-reserved TERM; PID1 and its Pod cgroup rechecked in exec."""
        from backend.onprem.core.errors import EvidenceUnavailable
        from backend.onprem.core.native_dispatch import KubeadmMutationKind
        if process.get('pod_uid') != pod['metadata']['uid']:
            raise EvidenceConflict('Foreign FreeRAN process signal')
        timeout = 8 if deadline is None else min(8, deadline-time.monotonic())
        if timeout <= 0:
            raise EvidenceUnavailable('Compensation cohort termination deadline exceeded')
        script = ('set -eu\nactual="$('+self._STOP_PROCESS_READ+')"\n[ "$actual" = '
            +shlex.quote(process['readback'])+' ]\nkill -TERM 1')
        # A timeout/error remains uncertain. The durable caller must only read
        # back and must never infer termination or retry this signal blindly.
        return self._write_runner(KubeadmMutationKind.TERMINAL_SIGNAL, {'pod': pod}, [
            'kubectl', '--context', self.context, '--namespace', self.namespace,
            'exec', pod['metadata']['name'], '-c', 'ue', '--', 'sh', '-ec', script],
            text=True, capture_output=True, timeout=timeout, check=False)

    def read_unestablished_pod(self, name, *, deadline):
        from backend.onprem.core.errors import EvidenceUnavailable
        from backend.onprem.runtime.ue.kubernetes import KubeadmReadKind
        remaining = deadline-time.monotonic()
        if remaining <= 0:
            raise EvidenceUnavailable('Compensation termination readback deadline exceeded')
        reader = getattr(self, '_metadata_pod_reader', None)
        if reader is not None:
            return reader.pod(name, deadline=deadline)
        result = self.read_runner(KubeadmReadKind.METADATA)([
            'kubectl', '--context', self.context, '--namespace', self.namespace,
            '--request-timeout='+str(max(.001, remaining))+'s', 'get', 'pod', name, '-o', 'json'],
            text=True, capture_output=True, timeout=remaining, check=False)
        return self._kubectl_result(result)

    def delete_stopped_unestablished_pod(self, pod):
        from backend.onprem.core.native_dispatch import KubeadmMutationKind
        from backend.onprem.domain.evidence.ue import stopped_native_ue_pod as stopped_pod
        stopped_pod(pod)
        meta = pod['metadata']
        self._write_kubectl(KubeadmMutationKind.POD_DELETE, {'pod': pod}, 'delete', '--raw',
            f'/api/v1/namespaces/{self.namespace}/pods/{meta["name"]}', '-f', '-',
            body={'apiVersion': 'v1', 'kind': 'DeleteOptions', 'preconditions': {
                'uid': meta['uid'], 'resourceVersion': meta['resourceVersion']},
                'propagationPolicy': 'Background'})

    """Opt-in driver. Pod TERM is free-ran-ue's normal NAS deregistration path."""

    backend = "free-ran-ue"

    def __init__(self, *args, image: str = UE_IMAGE, init_image: str = INIT_IMAGE, resource_profile=None,
                 use_environment_resources=True, **kwargs):
        super().__init__(*args, image=image, init_image=init_image, **kwargs)
        from backend.onprem.domain.capacity.pod_requests import UERequestsProfile
        from backend.onprem.runtime.resources.ue_requests import configured_ue_requests
        self.resource_profile = (configured_ue_requests() if resource_profile is None and use_environment_resources
                                 else resource_profile)
        if self.resource_profile is not None and (type(self.resource_profile) is not UERequestsProfile or not self.traffic_enabled):
            raise ValueError('Typed UE request profile requires native traffic-enabled driver')
        self.ran_evidence_transport = os.environ.get('CITYVERSE_ONPREM_RAN_EVIDENCE_TRANSPORT', 'kubectl')
        if self.ran_evidence_transport not in {'kubectl', 'pod-http'}:
            raise ValueError('Unsupported trusted RAN evidence transport')

    @property
    def resource_policy_digest(self):
        from backend.onprem.domain.capacity.pod_requests import resource_policy_digest
        from backend.onprem.runtime.ue.kubernetes import TRAFFIC_CLIENT_MEMORY_LIMIT
        return resource_policy_digest(getattr(self, 'resource_profile', None),
            traffic_enabled=self.traffic_enabled, traffic_memory_limit=TRAFFIC_CLIENT_MEMORY_LIMIT)

    def pod_manifest(self, generation: int, index: int, shard: dict):
        if 'device' in shard:
            from backend.onprem.domain.intents.device_contracts import (
                DeviceAllocation,
                DEVICE_SPATIAL_FIELDS,
            )
            from backend.onprem.runtime.ue.devices import FreeRanDeviceCompiler
            if self.device_profile is None:
                raise EvidenceIntegrityFault('FreeRAN device requires commissioned single-session profile')
            return FreeRanDeviceCompiler(self.device_profile).pod_manifest(self, generation, index,
                DeviceAllocation.from_dict(shard['device']),
                spatial_context={k:shard[k] for k in DEVICE_SPATIAL_FIELDS if k in shard})
        manifest = pod_manifest(generation, index, shard, self.namespace,
                                gnb_host=shard.get("spatialAccess", {}).get("endpoint"), image=self.image, init_image=self.init_image)
        if shard.get('spatialAccess'):
            manifest['metadata']['annotations']['cityverse.io/spatial-access'] = json.dumps(shard['spatialAccess'], sort_keys=True)
        if self.traffic_enabled:
            # The existing traffic worker only reads the shared network namespace.
            legacy = super().pod_manifest(generation, index, shard)
            manifest["spec"]["containers"].append(legacy["spec"]["containers"][1])
            manifest["spec"]["volumes"].append(legacy["spec"]["volumes"][-1])
        if self.resource_profile is not None:
            apply_ue_requests(self.resource_profile, manifest)
        manifest['metadata'].setdefault('annotations', {})['cityverse.io/runtime-policy-sha256'] = self.runtime_policy_digest
        return manifest

    def population_deregister(self, pod, supi):
        """Single-device TERM uses the deployed binary's normal NAS Stop path.

        The population journal dispatches this exactly once. Acknowledgement is
        never proof of release: AMF/SMF/PFCP absence remains mandatory.
        """
        try:
            supis = json.loads(pod.get('metadata', {}).get('annotations', {}).get('cityverse.io/supis', '[]'))
        except (TypeError, ValueError):
            raise EvidenceIntegrityFault('FreeRAN population allocation malformed') from None
        if supis != [supi] or self.device_profile is None or self.device_profile.driver != 'free-ran-ue':
            raise EvidenceConflict('FreeRAN population requires one owned device')
        return self.retire_owned_pod(pod, {})

    def ue_states(self, name, supis):
        # free-ran-ue has no nr-cli equivalent. Never invent NAS state from
        # creation annotations or historical logs.
        raise EvidenceIntegrityFault("free-ran-ue has no per-UE NAS status API")

    def observe_gnb_contexts(self, *, exec_timeout=12, parallel=False):
        """Read the current shared RAN, not fixed per-slice gNB assumptions."""
        from backend.onprem.runtime.sources.ran import commissioned_readouts
        from backend.onprem.core.time_codec import seconds,timestamp
        if type(exec_timeout) is not int or not 5 <= exec_timeout <= 30:
            raise ValueError('gNB observation timeout must be 5..30 seconds')
        native=commissioned_readouts(self,deadline=time.monotonic()+exec_timeout)
        readouts={}
        for name in sorted({s for proof in native.values() for s in proof['serviceIds']}):
            proofs=[proof for proof in native.values() if name in proof['serviceIds']]
            supis=sorted({s for proof in proofs for s in proof['supis']})
            readouts[name]=dict(ueCount=len(supis),supis=supis,spatialReadouts=proofs,
                observedAt=min((proof['observedAt'] for proof in proofs),key=seconds))
        return dict(source='free-ran-ue-gnb-api-ue-count',scope='commissioned-city-gnb',
            commissionedGnbCount=len(native),observedAt=timestamp(min(seconds(p['observedAt'])
            for p in native.values())),readouts=readouts)

    def retire_owned_pod(self, pod: dict, evidence: dict):
        """TERM only the exact owned binary; kubelet grace runs its NAS Stop().

        This is a shutdown *request*, not release proof. The base reconcile
        loop retains the terminating Pod fence and independently collected
        AMF/SMF/UPF residuals must disappear before any new allocation.
        """
        from backend.onprem.core.errors import EvidenceUnavailable
        meta = pod.get("metadata", {})
        name, uid = meta.get("name"), meta.get("uid")
        if (not isinstance(name, str) or not re.fullmatch(r"cv-ue-g[1-9][0-9]*-[0-9]+", name)
                or not isinstance(uid, str) or not uid
                or meta.get("labels", {}).get("cityverse.io/managed-by") != "onprem-ue-controller"
                or meta.get("deletionTimestamp")):
            raise EvidenceIntegrityFault("Free-RAN UE retirement ownership invalid")
        fresh = self._read_kubectl("get", "pod", name, "-o", "json")
        current = fresh.get("metadata", {})
        try:
            supis = json.loads(current.get("annotations", {}).get("cityverse.io/supis", "[]"))
        except (TypeError, ValueError):
            raise EvidenceIntegrityFault("Free-RAN UE retirement allocation malformed") from None
        specs = [item for item in fresh.get("spec", {}).get("containers", []) if item.get("name") == "ue"]
        if (current.get("uid") != uid or current.get("deletionTimestamp")
                or current.get("namespace") != self.namespace
                or current.get("labels", {}).get("cityverse.io/managed-by") != "onprem-ue-controller"
                or current.get("labels", {}).get("cityverse.io/generation")
                   != meta.get("labels", {}).get("cityverse.io/generation")
                or current.get("annotations", {}).get("cityverse.io/supis")
                   != meta.get("annotations", {}).get("cityverse.io/supis")
                or not isinstance(supis, list) or not 1 <= len(supis) <= self.batch_size
                or len(set(supis)) != len(supis)
                or any(not isinstance(s, str) or not re.fullmatch(r"imsi-[0-9]{15}", s) for s in supis)
                or len(specs) != 1 or specs[0].get("image") != self.image
                or specs[0].get("command") != ["/bin/sh", "-c"]
                or specs[0].get("args") != [f"exec ./free-ran-ue ue -c /run/fru/ue.json -n {len(supis)} -p 1"]
                or fresh.get("spec", {}).get("restartPolicy") != "Never"
                or fresh.get("spec", {}).get("terminationGracePeriodSeconds", 0) < 180):
            raise EvidenceConflict("Free-RAN UE Pod/process fence changed before normal deregistration")
        if fresh.get("status", {}).get("phase") != "Running":
            for row in evidence.get("ues", []):
                if row.get("supi") in supis and (row.get("amf", {}).get("registered") is True
                        or row.get("smf", {}).get("sessionCount", 0) > 0
                        or row.get("upf", {}).get("pfcpSeid")):
                    raise EvidenceUnavailable("Non-running UE retains native contexts; normal deregistration unavailable")
        # Raw DELETE uses UID preconditions and the Pod's default 180s grace.
        # No --force and no zero grace: the Go binary receives SIGTERM and
        # performs Stop() for every started UE before it exits.
        self.delete_owned_pod(fresh)
        return "graceful_deregistration_requested"
