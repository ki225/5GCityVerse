"""Dispatch native UE operations and watch their commissioned Kubernetes inventory."""
from __future__ import annotations
from contextvars import ContextVar
import math
import time
from concurrent.futures import ThreadPoolExecutor, TimeoutError as ReadTimeout
from threading import local




# Only leaf, bounded native READ transports enter this pool. Callers retain
# their own thread-owned host/SQLite scopes and never submit an outer census.
# Ordinary readers share four seats. Only the fifth and sixth independent
# inventory watch scopes can use the two extra process-wide seats.
_native_reads = ThreadPoolExecutor(max_workers=4, thread_name_prefix='native-read')


_inventory_watch_reads = ThreadPoolExecutor(max_workers=2, thread_name_prefix='inventory-watch')


_read_pool = ContextVar('native_read_pool', default=_native_reads)


_native_read_worker = local()


def run_reserved_inventory_watch(watch, *args, **kwargs):
    token = _read_pool.set(_inventory_watch_reads)
    try:
        return watch(*args, **kwargs)
    finally:
        _read_pool.reset(token)


def native_read(runner, *args, **kwargs):
    """Only bounded leaf I/O runs here; queue time belongs to the original timeout."""
    budget = kwargs.get('timeout')
    if type(budget) not in (int, float) or not math.isfinite(budget) or budget <= 0:
        raise ValueError('Positive finite native read timeout required')
    if getattr(_native_read_worker, 'active', False):
        raise ValueError('Native read workers cannot submit nested work')
    deadline = time.monotonic() + budget
    def execute():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError('Native read expired before transport entry')
        _native_read_worker.active = True
        try:
            return runner(*args, **dict(kwargs, timeout=remaining))
        finally:
            _native_read_worker.active = False
    future = _read_pool.get().submit(execute)
    def drain():
        # Cancellation cannot stop an already running transport. Its original
        # timeout still bounds it; do not release the caller's scope until it
        # actually exits, and never accept a late result as evidence.
        future.cancel()
        try:
            future.result()
        except BaseException:
            pass  # Preserve the original waiter error, not the cleanup result.
    try:
        return future.result(timeout=max(0, deadline-time.monotonic()))
    except ReadTimeout:
        drain()
        raise TimeoutError('Native read original deadline expired') from None
    except BaseException:
        drain()
        raise

from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable

from backend.onprem.core.settings import native_traffic_image
from backend.onprem.core.native_dispatch import KubeadmMutationKind
from enum import Enum
import base64
import hashlib
import inspect
import json
import logging
import os
import re
import shlex
import subprocess
from backend.onprem.runtime.ue.kubeadm_dispatch import _KubeadmDispatchMixin
from backend.onprem.runtime.ue.kubeadm_dispatch import _KubeadmReconciliationMixin
from backend.onprem.runtime.ue.kubeadm_retirement import _KubeadmRetirementMixin


LABEL = "cityverse.io/managed-by=onprem-ue-controller"


INIT_IMAGE = "python:3.11-slim@sha256:e41613d42d4891e4930f79523f93f81bbc7632584ec65e36ab055f41a800b41e"


TRAFFIC_IMAGE = native_traffic_image()


TRAFFIC_CLIENT_MEMORY_LIMIT = "256Mi"


PROCESS_READ = "readlink /proc/1/exe; awk '{print $22}' /proc/1/stat; cat /proc/sys/kernel/random/boot_id; awk '/^SigCgt:/ {print $2}' /proc/1/status"


CONFIG_INIT = """import json, os, socket
groups = json.load(open('/credentials/groups.json'))
credential = groups[int(os.environ['GROUP'])]
slice = {'sst': int(os.environ['SST']), 'sd': os.environ['SD']}
config = {'supi': os.environ['SUPI'], 'mcc': '208', 'mnc': '93',
 'key': credential['key'], 'op': credential['opc'], 'opType': 'OPC', 'amf': '8000',
 'imei': '356938035643803', 'imeiSv': '4370816125816151',
 'gnbSearchList': [socket.gethostbyname(os.environ['GNB'])],
 'uacAic': {'mps': False, 'mcs': False}, 'uacAcc': {'normalClass': 0, 'class11': False, 'class12': False, 'class13': False, 'class14': False, 'class15': False},
 'sessions': [{'type': 'IPv4', 'apn': 'internet', 'slice': slice}],
 'configured-nssai': [slice], 'default-nssai': [slice],
 'integrity': {'IA1': True, 'IA2': True, 'IA3': True},
 'ciphering': {'EA1': True, 'EA2': True, 'EA3': True},
 'integrityMaxRate': {'uplink': 'full', 'downlink': 'full'}}
with open('/run/ue/config.yaml', 'w') as f: json.dump(config, f)
os.chmod('/run/ue/config.yaml', 0o600)
"""


class KubeadmReadKind(Enum):
    METADATA = 'metadata'
    NATIVE_PROBE = 'native_probe'
    PROCESS = 'process'


class KubeadmDriver(
    _KubeadmDispatchMixin,
    _KubeadmReconciliationMixin,
    _KubeadmRetirementMixin,
):
    def __init__(self, context: str, namespace: str = "free5gc-onprem", *, batch_size: int = 50,
                 batch_interval: float = 30, image: str = "free5gc/ueransim:v4.0.1@sha256:4a6745b0c9f0c60173833f8bef89816324e84636e220917bdc682555a299e8ba",
                 init_image: str = INIT_IMAGE, tempo_ms: int = 500, runner=subprocess.run,
                 traffic_enabled: bool = False, terminal_authorizer=None, device_profile=None, final_mutation_guard=None,
                 typed_launch_burst: int = 1, typed_launch_max_pending: int = 8):
        from backend.onprem.domain.city.population import shards
        if not context or any(term in context.lower() for term in ("arn:", "eks", "docker-desktop", "minikube")):
            raise ValueError("An explicit on-prem kubeadm context is required")
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]*", namespace) or namespace in {"default", "kube-system"}:
            raise ValueError("A dedicated on-prem namespace is required")
        shards([], batch_size)
        if batch_interval < 2:
            raise ValueError("batch_interval must be at least two seconds")
        if type(tempo_ms) is not int or not 1 <= tempo_ms <= 60000:
            raise ValueError('tempo_ms must be an integer between 1 and 60000')
        if (type(typed_launch_burst) is not int or not 1 <= typed_launch_burst <= 10
                or type(typed_launch_max_pending) is not int or not 1 <= typed_launch_max_pending <= 20
                or typed_launch_burst > typed_launch_max_pending):
            raise ValueError('Typed launch requires burst 1..10 within pending ceiling 1..20')
        self.typed_launch_burst, self.typed_launch_max_pending = typed_launch_burst, typed_launch_max_pending
        self.context, self.namespace = context, namespace
        self.batch_size, self.batch_interval = batch_size, batch_interval
        self.image, self.init_image = image, init_image
        self._transport_runner = runner
        self._final_mutation_guard = None
        self._city_native_dispatch = None
        self._dispatch_port = ContextVar("kubeadm_dispatch_port_" + str(id(self)), default=None)
        if final_mutation_guard is not None:
            self.bind_final_mutation_guard(final_mutation_guard)
        self.device_profile = device_profile
        if device_profile is not None:
            from backend.onprem.domain.intents.device_contracts import DeviceDriverProfile
            from backend.onprem.runtime.ue.devices import DEVICE_CONFIG_PATCH, FREE_RAN_DEVICE_CONFIG_PATCH
            vendor = 'free-ran-ue' if getattr(self, 'backend', None) == 'free-ran-ue' else 'ueransim'
            if type(device_profile) is not DeviceDriverProfile or device_profile.driver!=vendor or image.split('@')[-1]!=device_profile.image_digest:
                raise ValueError('Explicit matching native device driver profile required')
            if vendor == 'free-ran-ue':
                from backend.onprem.runtime.ue.free_ran import CONFIG_INIT as native_init
                from dataclasses import asdict
                # The server-owned RAN allowlist and source receipt are part
                # of the launch capability consumed by admission, not mutable
                # request fields hidden behind the same configuration digest.
                patch = FREE_RAN_DEVICE_CONFIG_PATCH + json.dumps(asdict(device_profile), sort_keys=True)
            else:
                native_init, patch = CONFIG_INIT, DEVICE_CONFIG_PATCH
            self.reservation_configuration_digest=hashlib.sha256((native_init+patch).encode()).hexdigest()
        self.tempo_ms = tempo_ms
        self.traffic_enabled = traffic_enabled
        self.terminal_authorizer = terminal_authorizer
        self.owned_native_teardown = None  # Installed only by the typed pre-stop controller path.
        self.owned_native_nas = None
        self.owned_native_nas_ack = None
        self.last_launch = 0.0
        self._deregistered_pod_uids = {}
        self._quiescent_pod_uids = {}
        self._deregister_attempts = {}
        self._retirement_cursor = 0
        metadata_transport = os.environ.get('CITYVERSE_ONPREM_K8S_POD_READ_TRANSPORT', 'kubectl')
        if metadata_transport not in {'kubectl', 'api-https'}:
            raise ValueError('Unsupported trusted Kubernetes Pod read transport')
        self._metadata_pod_reader = None
        if metadata_transport == 'api-https':
            # Local import avoids a cycle: the fixed reader shares LABEL.
            from backend.onprem.runtime.sources.kubernetes import KubernetesPodRead
            self._metadata_pod_reader = KubernetesPodRead(context, namespace)

    @property
    def runtime_policy_digest(self):
        """Pacing/resources/authority scope seal, separate from PDU initializer compatibility."""
        return hashlib.sha256(json.dumps(dict(schema='cityverse.ue-runtime-policy/v1',
            typed_launch_burst=self.typed_launch_burst, typed_launch_max_pending=self.typed_launch_max_pending,
            batch_interval=self.batch_interval, context=self.context, namespace=self.namespace,
            image=self.image, init_image=self.init_image,
            pdu_configuration_digest=getattr(self, 'reservation_configuration_digest', None),
            resource_policy_sha256=getattr(self, 'resource_policy_digest', None)),
            sort_keys=True, separators=(',', ':')).encode()).hexdigest()

    def bind_final_mutation_guard(self, guard):
        """One instance, before lifespan. A recovery owner cannot silently unbind."""
        if not callable(guard) or inspect.iscoroutinefunction(guard) or self._final_mutation_guard is not None:
            raise ValueError('Final Kubernetes mutation guard must bind exactly once')
        self._final_mutation_guard = guard

    def bind_city_native_dispatch(self, authority, snapshot_reader):
        """Bind the independent durable city gate before any city transport entry."""
        if (self._city_native_dispatch is not None or not callable(snapshot_reader)
                or not all(callable(getattr(authority, name, None)) for name in
                    ('claim_city_native_dispatch', 'finish_city_native_dispatch'))):
            raise ValueError('Durable city native dispatch gate must bind exactly once')
        self._city_native_dispatch = (authority, snapshot_reader)

    # Commission bound once by the final mutation guard; None skips latency reconciliation.
    latency_commission = None
    activation_latency_results = {}
    # Segmented latency actuator (runtime/ue/latency_reconcile.py): scenario position reader and last snapshot.
    latency_position_reader = None
    latency_results = {}
    latency_cache = {}               # pod -> (pod uid, plan sha256) of the last applied rules
    latency_topology_source = None   # injected by deploy_gnb/deploy_upf; None = compiled city

    def bind_latency(self, commission, *, position_reader=None):
        if self.latency_commission is None:
            self.latency_commission = commission
            self.activation_latency_results = {}
            self.latency_results = {}
            self.latency_cache = {}
        if self.latency_position_reader is None and callable(position_reader):
            self.latency_position_reader = position_reader

    def read_runner(self, kind):
        """Explicit trusted read-callsite DI; never classifies arbitrary argv."""
        if type(kind) is not KubeadmReadKind:
            raise ValueError('Typed Kubernetes read kind required')
        def read(*args, **kwargs):
            def transport(*args, **kwargs):
                token = self._dispatch_port.set(kind)
                try:
                    return self.runner(*args, **kwargs)
                finally:
                    self._dispatch_port.reset(token)
            return native_read(transport, *args, **kwargs)
        return read

    def read_list_fence(self, args, opening_version, closing_version, *, timeout, accept_modified=None):
        """Prove an unchanged list interval; EOF alone is never a progress proof.

        Versions remain opaque. A BOOKMARK supplies the closing revision; an
        Exact list at that revision supplies its state. Only MODIFIED events
        explicitly checked by the caller's fact projector may be equivalent;
        membership changes, expired history and missing progress always block.
        """
        from urllib.parse import urlencode
        started=time.monotonic()
        if (type(timeout) not in (int,float) or not math.isfinite(timeout) or timeout <= 1
                or any(type(v) is not str or not v for v in (opening_version,closing_version))):
            raise ValueError('Bounded list watch and exact versions required')
        route, query = self._complete_list_route(tuple(args))
        bookmark = None

        watch_seconds = min(5, max(1, int(timeout) - 1))

        def failed(reason):
            logging.getLogger(__name__).warning(
                "Kubernetes list watch ended scope=%s openingVersion=%r requestedClosingVersion=%r "
                "bookmarkVersion=%r elapsedSeconds=%.3f serverTimeoutSeconds=%d reason=%s",
                args[1], opening_version, closing_version, bookmark,
                time.monotonic() - started, watch_seconds, reason,
            )
            return EvidenceUnavailable(reason)

        query.pop('limit')
        query.update(watch='true',resourceVersion=opening_version,allowWatchBookmarks='true',
                     timeoutSeconds=str(watch_seconds))
        command=['kubectl','--context',self.context,'--namespace',self.namespace,
                 'get','--raw',route+'?'+urlencode(query)]
        try:
            result=self.read_runner(KubeadmReadKind.METADATA)(command,input=None,text=True,
                capture_output=True,timeout=timeout,check=False)
        except (TimeoutError, subprocess.TimeoutExpired):
            raise failed('watch_deadline_expired') from None
        except OSError:
            raise failed('watch_transport_failed') from None
        if result.returncode:
            raise failed('watch_command_failed')
        modified=0
        for line in result.stdout.splitlines():
            try:
                event=json.loads(line)
            except ValueError:
                raise failed('watch_invalid_json') from None
            event_type = event.get('type') if isinstance(event, dict) else None
            if event_type == 'ERROR':
                status = event.get('object')
                expired = isinstance(status, dict) and status.get('code') == 410
                raise failed('watch_history_expired' if expired else 'watch_server_error')
            if event_type in ('ADDED', 'DELETED'):
                raise failed('watch_membership_changed')
            if event_type == 'MODIFIED':
                try:
                    equivalent = callable(accept_modified) and accept_modified(event.get('object')) is True
                except ValueError:
                    raise failed('watch_invalid_projected_object') from None
                if equivalent:
                    modified += 1
                    continue
                _log_changed_event(event.get('object'), opening_version, closing_version)
                raise failed('watch_object_changed')
            if event_type != 'BOOKMARK':
                raise failed('watch_unknown_event')
            obj=event.get('object')
            meta=obj.get('metadata') if isinstance(obj,dict) else None
            version=meta.get('resourceVersion') if isinstance(meta,dict) else None
            if type(version) is not str or not version:
                raise failed('watch_invalid_bookmark')
            bookmark=version
        if bookmark is None:
            raise failed('watch_ended_without_bookmark')
        # Do not compare/increment opaque versions or treat stream EOF as proof.
        # Read the exact state covered by the server's progress bookmark.
        remaining=timeout-(time.monotonic()-started)
        if remaining<=0:
            raise failed('exact_list_deadline_expired')
        route,query=self._complete_list_route(tuple(args))
        query.update(resourceVersion=bookmark,resourceVersionMatch='Exact')
        command=['kubectl','--context',self.context,'--namespace',self.namespace,
                 'get','--raw',route+'?'+urlencode(query)]
        try:
            closing=self._kubectl_result(self.read_runner(KubeadmReadKind.METADATA)(command,input=None,text=True,
                capture_output=True,timeout=remaining,check=False))
        except (TimeoutError, subprocess.TimeoutExpired):
            raise failed('exact_list_deadline_expired') from None
        except (EvidenceUnavailable, OSError, ValueError):
            raise failed('exact_list_unavailable') from None
        metadata = closing.get('metadata') if isinstance(closing, dict) else None
        if not isinstance(metadata, dict) or metadata.get('resourceVersion') != bookmark:
            raise failed('exact_list_wrong_version')
        return dict(schemaVersion='cityverse.list-watch-fence/v1',openingVersion=opening_version,
                    requestedClosingVersion=closing_version,closingVersion=bookmark,
                    complete=True,changed=False,verifiedEquivalentUpdates=modified,closingList=closing)

    def _read_kubectl(self, *args, timeout=None, max_response_bytes=None):
        if timeout is not None and (type(timeout) not in (int, float)
                or not math.isfinite(timeout) or timeout <= 0):
            raise ValueError('Positive finite Kubernetes read timeout required')
        if max_response_bytes is not None and (type(max_response_bytes) is not int or max_response_bytes <= 0):
            raise ValueError('Positive Kubernetes response byte limit required')
        if (timeout is None and max_response_bytes is None
                and self._final_mutation_guard is None and self._city_native_dispatch is None):
            return self.kubectl(*args)  # Preserve the ordinary legacy injection seam.
        if '--chunk-size=0' in args:
            from urllib.parse import urlencode
            route,query=self._complete_list_route(args)
            args=('get','--raw',route+'?'+urlencode(query))
        command = ['kubectl', '--context', self.context, '--namespace', self.namespace, *args]
        return self._kubectl_result(self.read_runner(KubeadmReadKind.METADATA)(command,
            input=None, text=True, capture_output=True, timeout=30 if timeout is None else timeout, check=False),
            max_response_bytes=max_response_bytes)

    def read_pod_watch(self, resource_version, *, timeout, node_name=None):
        """Read deltas for namespace Pods or all Pods bound to one Node."""
        from urllib.parse import urlencode
        if (type(resource_version) is not str or not resource_version
                or type(timeout) not in (int, float) or not math.isfinite(timeout) or timeout <= 0):
            raise ValueError('Bounded Pod watch and resource version required')
        scope = () if node_name is None else ('--all-namespaces', '--field-selector', 'spec.nodeName=' + node_name)
        route, query = self._complete_list_route(('get', 'pods', *scope, '--chunk-size=0', '-o', 'json'))
        query.pop('limit')
        query.update(watch='true', resourceVersion=resource_version, allowWatchBookmarks='true', timeoutSeconds='1')
        command = ['kubectl', '--context', self.context, '--namespace', self.namespace,
                   'get', '--raw', route + '?' + urlencode(query)]
        result = self.read_runner(KubeadmReadKind.METADATA)(command, input=None, text=True,
            capture_output=True, timeout=timeout, check=False)
        if (result.returncode or type(result.stdout) is not str
                or len(result.stdout.encode('utf-8')) > 8 * 1024 * 1024):
            raise EvidenceUnavailable('Pod watch unavailable')
        return tuple(json.loads(line) for line in result.stdout.splitlines() if line.strip())

    def _reconcile_metadata(self, *, namespace=False):
        reader = getattr(self, '_metadata_pod_reader', None)
        if reader is None:
            return (self._read_kubectl('get', 'namespace', self.namespace, '-o', 'json') if namespace
                    else self._read_kubectl('get', 'pods', '-l', LABEL, '-o', 'json'))
        deadline = time.monotonic() + 5
        try:
            return (reader.namespace_record(deadline=deadline) if namespace
                    else reader.pods(deadline=deadline, managed=True))
        except EvidenceUnavailable:
            raise EvidenceUnavailable('Explicit-target Kubernetes operation failed') from None

    def observe_gnb_contexts(self):
        """Read four gNB UE context counts without mutating RAN state."""
        from backend.onprem.core.settings import SLICES
        from backend.onprem.core.time_codec import seconds
        from backend.onprem.core.time_codec import timestamp
        if self.device_profile is not None:
            from backend.onprem.runtime.sources.ueransim import NativeDeviceRanReader
            reader=getattr(self,'device_ran_reader',None)
            if not isinstance(reader,NativeDeviceRanReader) or reader.driver is not self:
                raise EvidenceUnavailable('Commissioned isolated gNB context reader unavailable')
            return reader.context_proof()
        try:
            pods = self._read_kubectl('get', 'pods', '-o', 'json').get('items', [])
            result = {}
            for name in SLICES:
                matches = [p for p in pods if p.get('metadata', {}).get('name', '').startswith('gnb-' + name + '-')]
                if len(matches) != 1:
                    raise EvidenceUnavailable('gNB context observation unavailable')
                identity = self._gnb_identity(matches[0], name)
                self._check_gnb_identity(name, identity)
                base = ['kubectl', '--context', self.context, '--namespace', self.namespace,
                        'exec', identity['pod'], '-c', identity['container'], '--',
                        'timeout', '5', '/ueransim/nr-cli']
                dumped = self.read_runner(KubeadmReadKind.NATIVE_PROBE)(base + ['--dump'], text=True, capture_output=True, timeout=12, check=False)
                node = dumped.stdout.strip() if dumped.returncode == 0 else ''
                if not re.fullmatch(r'\S+', node):
                    raise EvidenceUnavailable('gNB context observation unavailable')
                counted = self.read_runner(KubeadmReadKind.NATIVE_PROBE)(base + [node, '--exec', 'ue-count'],
                                      text=True, capture_output=True, timeout=12, check=False)
                count = counted.stdout.strip() if counted.returncode == 0 else ''
                if not re.fullmatch(r'[0-9]+', count):
                    raise EvidenceUnavailable('gNB context observation unavailable')
                self._check_gnb_identity(name, identity)
                result[name] = {**identity, 'node': node, 'ueCount': int(count),
                                'observedAt': timestamp(time.time())}
            return {'source': 'native-gnb-nr-cli-ue-count',
                    'scope': 'four-kubeadm-gnb-pods',
                    'observedAt': timestamp(min(seconds(row['observedAt']) for row in result.values())),
                    'readouts': result}
        except (subprocess.TimeoutExpired, OSError, KeyError, TypeError, ValueError, json.JSONDecodeError):
            raise EvidenceUnavailable('gNB context observation unavailable') from None

    def pod_manifest(self, generation: int, index: int, shard: dict):
        from backend.onprem.core.settings import SLICES
        from backend.onprem.runtime.traffic.pod import manager_container
        if 'device' in shard:
            from backend.onprem.domain.intents.device_contracts import (
                DeviceAllocation,
                DEVICE_SPATIAL_FIELDS,
            )
            from backend.onprem.runtime.ue.devices import UeransimDeviceCompiler
            if self.device_profile is None:
                raise EvidenceIntegrityFault('Device generation requires explicit multi-session driver profile')
            return UeransimDeviceCompiler(self.device_profile).pod_manifest(
                self,generation,index,DeviceAllocation.from_dict(shard['device']),
                spatial_context={k:shard[k] for k in DEVICE_SPATIAL_FIELDS if k in shard})
        name = shard["slice"]
        manifest = {"apiVersion": "v1", "kind": "Pod", "metadata": {
            "name": f"cv-ue-g{generation}-{index}", "namespace": self.namespace,
            "labels": {"cityverse.io/managed-by": "onprem-ue-controller", "cityverse.io/generation": str(generation), "cityverse.io/slice": name},
            "annotations": {"cityverse.io/supis": json.dumps(shard["supis"])}},
            "spec": {"restartPolicy": "Never", "terminationGracePeriodSeconds": 30,
                     "automountServiceAccountToken": False, "nodeSelector": {"cityverse.io/role": "ran"},
                     "initContainers": [{"name": "config", "image": self.init_image,
                                         "command": ["python", "-c", CONFIG_INIT],
                                         "env": [{"name": key, "value": str(value)} for key, value in {
                                             "GROUP": shard["credentialGroup"], "SST": SLICES[name]["sst"], "SD": SLICES[name]["sd"],
                                             "SUPI": shard["supis"][0], "GNB": shard.get("spatialAccess", {}).get("endpoint", f"gnb-{name}")}.items()],
                                         "volumeMounts": [{"name": "credentials", "mountPath": "/credentials", "readOnly": True}, {"name": "config", "mountPath": "/run/ue"}]}],
                     "containers": [{"name": "ue", "image": self.image,
                                     "command": ["/ueransim/nr-ue", "-c", "/run/ue/config.yaml", "-t", str(self.tempo_ms), "-n", str(len(shard["supis"]))],
                                     "securityContext": {"privileged": True},
                                     "resources": {"requests": {"cpu": "100m", "memory": "128Mi"}, "limits": {"memory": "1Gi"}},
                                     "volumeMounts": [{"name": "config", "mountPath": "/run/ue", "readOnly": True}, {"name": "tun", "mountPath": "/dev/net/tun"}]}],
                     "volumes": [{"name": "credentials", "secret": {"secretName": "cityverse-ue-credentials", "defaultMode": 256}},
                                 {"name": "config", "emptyDir": {"medium": "Memory"}},
                                 {"name": "tun", "hostPath": {"path": "/dev/net/tun", "type": "CharDevice"}}]}}
        if self.traffic_enabled:
            # Shared Pod network namespace exposes actual UE TUNs without a
            # device mount or NET_ADMIN; workers never alter interfaces/routes.
            manifest["spec"]["containers"].append({"name": "traffic", "image": TRAFFIC_IMAGE,
                # Keep Bash as PID 1 to reap orphaned exec-worker descendants.
                "command": ["bash", "-c", "trap 'exit 0' TERM INT; while :; do sleep 1 & wait $!; done"],
                "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                                    "capabilities": {"drop": ["ALL"], "add": ["NET_RAW"]}},
                # A 50 UE bidirectional batch starts 100 bounded client
                # process trees in this sidecar, matching receiver capacity.
                "resources": {"requests": {"cpu": "50m", "memory": "64Mi"},
                              "limits": {"memory": TRAFFIC_CLIENT_MEMORY_LIMIT}},
                "volumeMounts": [{"name": "traffic-tmp", "mountPath": "/tmp"}]})
            manager_container(manifest["spec"]["containers"][-1], image=TRAFFIC_IMAGE)
            # Detached batches retain one sealed aggregate per token.  64 MiB
            # covers several measured five-shard rounds plus the bounded
            # in-flight duplicate set; it is a limit, not a reservation.
            manifest["spec"]["volumes"].append({"name": "traffic-tmp", "emptyDir": {"sizeLimit": "64Mi"}})
        if shard.get('spatialAccess'):
            manifest['metadata']['annotations']['cityverse.io/spatial-access'] = json.dumps(shard['spatialAccess'], sort_keys=True)
        return manifest

    def owned_failed_drain_pods(self,current,owned_snapshot):
        """Read exact terminal owned Pods; no native mutation or running bypass."""
        from backend.onprem.domain.city.population import shards
        expected={}
        for fallback,unit in enumerate(shards(current['allocation'],self.batch_size)):
            manifest=self.pod_manifest(current['generation'],unit.get('podIndex',fallback),unit)
            expected[manifest['metadata']['name']]=manifest
        pins={}
        for row in [*owned_snapshot.get('perUe',[]),*owned_snapshot.get('devices',[])]:
            if row.get('supi') and row.get('podUid'):
                if row['supi'] in pins and pins[row['supi']]!=row['podUid']:
                    raise EvidenceConflict('Owned drain original Pod identities conflict')
                pins[row['supi']]=row['podUid']
        records=[]
        for pod in self.read_pods().get('items',[]):
            meta=pod.get('metadata',{})
            if meta.get('labels',{}).get('cityverse.io/managed-by')!='onprem-ue-controller':
                continue
            reference=expected.get(meta.get('name'))
            if (reference is None or not meta.get('uid') or meta.get('namespace')!=self.namespace
                    or any(meta.get('labels',{}).get(k)!=v for k,v in reference['metadata']['labels'].items())
                    or any(meta.get('annotations',{}).get(k)!=v for k,v in reference['metadata'].get('annotations',{}).items())):
                raise EvidenceConflict('Owned drain residual Pod ownership differs')
            spec,status=pod.get('spec',{}),pod.get('status',{})
            if (any(spec.get(k)!=reference['spec'].get(k) for k in ('volumes','nodeSelector'))
                    or (spec.get('securityContext') or {})!=(reference['spec'].get('securityContext') or {})
                    or any(spec.get(k) for k in ('hostNetwork','hostPID','hostIPC','shareProcessNamespace','ephemeralContainers'))):
                raise EvidenceConflict('Owned drain residual Pod namespace or volume specification changed')
            quiescent_device=False
            if self.device_profile is not None and status.get('phase')=='Running':
                states={c['name']:c for c in status.get('containerStatuses',[])}
                ue=states.get('ue',{})
                if (set(states)=={'ue','traffic'} and ue.get('state',{}).get('terminated',{}).get('exitCode')==0
                        and ue.get('ready') is False and states['traffic'].get('restartCount')==0
                        and len(status.get('initContainerStatuses',[]))==len(spec.get('initContainers',[]))
                        and all(row.get('state',{}).get('terminated',{}).get('exitCode')==0
                                for row in status.get('initContainerStatuses',[]))):
                    probe=self.read_runner(KubeadmReadKind.PROCESS)(['kubectl','--context',self.context,'--namespace',self.namespace,'exec',meta['name'],'-c','traffic','--','sh','-c',
                        'printf "SELF %s\\n" "$$"; readlink /proc/1/exe; for p in /proc/[0-9]*; do read -r comm < "$p/comm" || exit 1; printf "%s %s\\n" "${p##*/}" "$comm"; done'],text=True,capture_output=True,timeout=8,check=False)
                    lines=probe.stdout.splitlines()
                    if probe.returncode==0 and len(lines)==4 and lines[0].startswith('SELF ') and lines[1]=='/usr/local/bin/cityverse-traffic-manager':
                        self_pid=lines[0].split()[1]
                        process_rows=[line.split(' ',1) for line in lines[2:]]
                        quiescent_device=(set(row[0] for row in process_rows)=={'1',self_pid}
                            and next(row[1] for row in process_rows if row[0]==self_pid)=='sh'
                            and next(row[1] for row in process_rows if row[0]=='1').startswith('cityverse-traff'))
            if (not quiescent_device and (status.get('phase') not in {'Failed','Succeeded'}
                    or any(s.get('state',{}).get('running') or s.get('ready') is True
                           for category in ('containerStatuses','initContainerStatuses') for s in status.get(category,[]))) or spec.get('restartPolicy')!='Never'):
                raise EvidenceConflict('Owned quarantine drain refuses a potentially running Pod')
            for category in ('containers','initContainers'):
                observed={c['name']:c for c in spec.get(category,[])}
                wanted={c['name']:c for c in reference['spec'].get(category,[])}
                from backend.onprem.domain.evidence.identity import sealed_container_fields
                if set(observed)!=set(wanted) or any(not sealed_container_fields(observed[name],row,
                        ('image','command','args','env','envFrom','volumeMounts','securityContext')) for name,row in wanted.items()):
                    raise EvidenceConflict('Owned drain residual Pod launch specification changed')
            supis=json.loads(meta['annotations']['cityverse.io/supis'])
            if any(s in pins and pins[s]!=meta['uid'] for s in supis):
                raise EvidenceConflict('Owned drain residual Pod UID differs from original round')
            records.append({'name':meta['name'],'uid':meta['uid'],'generation':current['generation'],
                'supis':supis,'phase':status['phase'],'containerStates':status.get('containerStatuses',[]),
                'initStates':status.get('initContainerStatuses',[])})
        return sorted(records,key=lambda r:r['name'])

    def _quiescent_device_sidecar(self,pod):
        """A terminated native UE cannot send NAS; manager must have no child."""
        if self.device_profile is None or pod.get('status',{}).get('phase')!='Running':return False
        states={r['name']:r for r in pod['status'].get('containerStatuses',[])}
        if (set(states)!={'ue','traffic'} or states['ue'].get('state',{}).get('terminated',{}).get('exitCode')!=0
                or states['ue'].get('ready') is not False or states['traffic'].get('restartCount')!=0
                or len(pod['status'].get('initContainerStatuses',[]))!=len(pod['spec'].get('initContainers',[]))
                or any(r.get('state',{}).get('terminated',{}).get('exitCode')!=0 for r in pod['status'].get('initContainerStatuses',[]))):return False
        probe=self.read_runner(KubeadmReadKind.PROCESS)(['kubectl','--context',self.context,'--namespace',self.namespace,'exec',pod['metadata']['name'],'-c','traffic','--','sh','-c',
            'printf "SELF %s\\n" "$$"; readlink /proc/1/exe; for p in /proc/[0-9]*; do read -r comm < "$p/comm" || exit 1; printf "%s %s\\n" "${p##*/}" "$comm"; done'],text=True,capture_output=True,timeout=8,check=False)
        lines=probe.stdout.splitlines()
        if probe.returncode or len(lines)!=4 or not lines[0].startswith('SELF ') or lines[1]!='/usr/local/bin/cityverse-traffic-manager':return False
        rows=[line.split(' ',1) for line in lines[2:]];self_pid=lines[0].split()[1]
        return (all(len(r)==2 for r in rows) and {r[0] for r in rows}=={'1',self_pid}
            and next(r[1] for r in rows if r[0]==self_pid)=='sh' and next(r[1] for r in rows if r[0]=='1').startswith('cityverse-traff'))

    def ue_states(self, name, supis):
        import yaml
        lines = ['set -eu']
        for index, supi in enumerate(supis):
            lines.append(f"(value=$(/ueransim/nr-cli {shlex.quote(supi)} --exec status); printf '%s\\t%s\\n' {shlex.quote(supi)} \"$(printf '%s' \"$value\" | base64 | tr -d '\\n')\") &")
            if (index + 1) % 32 == 0: lines.append('wait')
        lines.append('wait')
        result = self.read_runner(KubeadmReadKind.PROCESS)(['kubectl', '--context', self.context, '--namespace', self.namespace,
                              'exec', name, '-c', 'ue', '--', 'sh', '-c', '\n'.join(lines)],
                             text=True, capture_output=True, timeout=12, check=False)
        states = {}
        if result.returncode == 0:
            for line in result.stdout.splitlines():
                fields = line.split('\t')
                if len(fields) != 2 or fields[0] in states:
                    raise EvidenceIntegrityFault('Malformed UE quiescence observation')
                value = yaml.safe_load(base64.b64decode(fields[1], validate=True))
                if not isinstance(value, dict): raise EvidenceIntegrityFault('Malformed UE state')
                states[fields[0]] = value
        if set(states) != set(supis): raise EvidenceUnavailable('Incomplete UE state observation')
        return states

    def terminal_process(self, name):
        result = self.read_runner(KubeadmReadKind.PROCESS)(['kubectl', '--context', self.context, '--namespace', self.namespace,
                              'exec', name, '-c', 'ue', '--', 'sh', '-ec', PROCESS_READ],
                             text=True, capture_output=True, timeout=8, check=False)
        fields = result.stdout.strip().splitlines()
        if (result.returncode or len(fields) != 4 or fields[0] != '/ueransim/nr-ue'
                or not fields[1].isdigit() or int(fields[1]) <= 0
                or not re.fullmatch(r'[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}', fields[2])
                or not re.fullmatch(r'[0-9a-fA-F]{16}', fields[3])
                or not int(fields[3], 16) & (1 << 14)):
            raise EvidenceUnavailable('Terminal shutdown process identity or TERM handler unavailable')
        return {'pid': 1, 'exe': fields[0], 'startTicks': int(fields[1]), 'bootId': fields[2], 'sigCgt': fields[3]}

    def _terminal_signal(self, name, process, *, target=None):
        expected_lines = [process['exe'], str(process['startTicks']), process['bootId'], process['sigCgt']]
        script = 'set -eu\nactual="$(' + PROCESS_READ + ')"\n[ "$actual" = ' + shlex.quote('\n'.join(expected_lines)) + ' ]\nkill -TERM 1'
        try:
            self._write_runner(KubeadmMutationKind.TERMINAL_SIGNAL, target or {'pod_name':name,'process':process}, ['kubectl', '--context', self.context, '--namespace', self.namespace, 'exec', name,
                         '-c', 'ue', '--', 'sh', '-ec', script], text=True, capture_output=True, timeout=8, check=False)
        except (subprocess.TimeoutExpired, OSError):
            pass  # Durable claim is uncertain, never resend.
        return 'signal_outcome_unverified'

    def cleanup(self, generation: int, evidence=None):
        namespace = self._read_kubectl("get", "namespace", self.namespace, "-o", "json")
        if namespace.get("metadata", {}).get("labels", {}).get("cityverse.io/platform") != "kubeadm":
            raise EvidenceIntegrityFault("Namespace is not an approved kubeadm target")
        pods = self._read_kubectl("get", "pods", "-l", f"{LABEL},cityverse.io/generation={generation}", "-o", "json").get("items", [])
        if pods:
            if any(p.get('metadata', {}).get('labels', {}).get('cityverse.io/generation') != str(generation) for p in pods):
                raise EvidenceConflict('Cleanup Pod generation differs from exact requested generation')
            self._retire_cohort(pods, evidence or {}, maximum_generation=generation, watchdog_ack_only=True)
        return not pods


_KNOWN_FIELD_MANAGERS = frozenset({'kubelet', 'kube-controller-manager', 'kube-scheduler', 'kubectl-patch',
                                   'kubectl-edit', 'kubectl-client-side-apply', 'kubectl', 'python', 'OpenAPI-Generator'})


def _log_changed_event(obj, opening_version, closing_version):
    """Closed-vocabulary diagnosis of which writer modified an object under a list fence."""
    try:
        meta = obj.get('metadata', {}) if isinstance(obj, dict) else {}
        managers = set()
        for row in meta.get('managedFields', []):
            if not isinstance(row, dict):
                continue
            name = row.get('manager') if row.get('manager') in _KNOWN_FIELD_MANAGERS else 'other'
            sub = row.get('subresource') if row.get('subresource') in (None, 'status') else 'other'
            managers.add('%s:%s' % (name, sub or '-'))
        kind = obj.get('kind') if isinstance(obj, dict) else None
        phase = (obj.get('status') or {}).get('phase') if isinstance(obj, dict) else None
        logging.getLogger(__name__).warning(
            'Kubernetes list watch changed object kind=%s eventVersion=%r openingVersion=%r closingVersion=%r '
            'managers=%s phase=%s',
            kind if kind in ('Pod', 'Node', 'Deployment', 'StatefulSet', 'ReplicaSet') else 'other',
            meta.get('resourceVersion'), opening_version, closing_version, sorted(managers),
            phase if phase in ('Pending', 'Running', 'Succeeded', 'Failed', 'Unknown') else 'other')
    except Exception:
        pass
