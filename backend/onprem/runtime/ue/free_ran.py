"""Pinned FreeRAN Kubernetes launch and owned native mutation adapter."""
from __future__ import annotations
import json
import re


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
