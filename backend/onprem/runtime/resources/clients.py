"""resource clients responsibilities."""
from backend.onprem.core.time_codec import NO_SKEW_WINDOW, is_fresh
from backend.onprem.runtime.clients.native_http import NoRedirect
from backend.onprem.core.errors import ActuationBlocked
import math
import time
import os
import json
import re
import subprocess
from urllib.parse import urlsplit
from urllib.request import ProxyHandler, Request, build_opener
from backend.onprem.domain.intents.action_contracts import UPF_ACTIONS

class FixedOriginApplicationControlApi:
    """Authenticated port for an operator's native application controller.

    The existing UPF controller does not implement these routes. Applications
    remain not_configured until their separate controller proves CAS support.
    """
    def __init__(self, client):
        self.client = client

    def capabilities(self):
        return self.client.commissioned('applications')

    def inspect(self, target_id):
        return self.client.call('applications/read', {'target_id': target_id})

    def endpoint(self, target_id):
        return self.client.call('applications/endpoint-read', {'target_id': target_id})

    def stream_reader(self, target_id, expected_uid, *, direction):
        return FixedOriginApplicationStreamReader(self.client, target_id, expected_uid, direction)

    def drain(self, target_id, *, owner_id, operation_id, expected_version):
        return self.client.call('applications/drain', dict(target_id=target_id,
            owner_id=owner_id, operation_id=operation_id, expected_version=expected_version))

    def deploy(self, target_id, *, template_id, node_id, owner_id, operation_id, expected_version):
        return self.client.call('applications/deploy', dict(target_id=target_id, template_id=template_id,
            node_id=node_id, owner_id=owner_id, operation_id=operation_id, expected_version=expected_version))

    def remove(self, target_id, *, owner_id, operation_id, expected_version):
        return self.client.call('applications/remove', dict(target_id=target_id,
            owner_id=owner_id, operation_id=operation_id, expected_version=expected_version))

    def restore(self, target_id, before, *, owner_id, operation_id, expected_version):
        return self.client.call('applications/restore', dict(target_id=target_id, before=before,
            owner_id=owner_id, operation_id=operation_id, expected_version=expected_version))


class FixedOriginApplicationStreamReader:
    """Read only the approved native listener through its fixed controller."""
    def __init__(self, client, target_id, expected_uid, direction):
        self.client, self.target_id, self.expected_uid, self.direction = client, target_id, expected_uid, direction

    def _call(self, route, deadline, **fields):
        remaining = deadline - time.monotonic()
        if not math.isfinite(remaining) or remaining <= 0:
            raise ActuationBlocked('Native application stream deadline expired')
        budget = min(10, self.client.timeout, remaining)
        # Send a duration, never an absolute monotonic clock from another host.
        return self.client.call(route, dict(target_id=self.target_id, expected_uid=self.expected_uid,
            direction=self.direction, budget_seconds=budget, **fields), timeout=budget)

    def probe(self, deadline):
        return self._call('applications/stream-probe', deadline)

    def read(self, cookie, cursor, deadline):
        return self._call('applications/stream-read', deadline, cookie=cookie, cursor=cursor)




class FixedOriginSessionQerApi:
    """HTTP transport for a commissioned exact-session SMF endpoint, never the legacy SUPI endpoint.

    Existing deployments advertising only supi-only remain not_configured. The
    commissioning reader must verify exact selectors AND native version/owner CAS.
    """
    def __init__(self, origin, *, capability_reader=None, inventory_reader=None,
                 timeout=5, opener=None):
        parsed = urlsplit(origin)
        if (parsed.scheme not in {"http", "https"} or not parsed.hostname
                or parsed.username or parsed.password or parsed.path not in ("", "/")
                or parsed.query or parsed.fragment or not 0 < timeout <= 10):
            raise ValueError("A fixed native SMF origin and bounded timeout are required")
        self.origin, self.timeout = origin.rstrip("/"), timeout
        self.capability_reader = capability_reader
        self.inventory_reader = inventory_reader
        self.opener = opener or build_opener(ProxyHandler({}), NoRedirect())

    def capability(self):
        if self.capability_reader:
            return self.capability_reader()
        return self._native_read("/nsmf-oam/v1/session-qer-capability")

    def inventory(self, session_keys):
        if self.inventory_reader:
            return self.inventory_reader(session_keys)
        return self._native_read("/nsmf-oam/v1/session-qer-inventory", {"session_keys": session_keys})

    def active_inventory(self):
        return self._native_read("/nsmf-oam/v1/session-active-inventory")

    def _native_read(self, path, payload=None):
        from backend.onprem.runtime.clients.native_http import open_native_read
        req = Request(self.origin + path,
            data=None if payload is None else json.dumps(payload).encode(),
            method="GET" if payload is None else "POST",
            headers={"Content-Type": "application/json"})
        try:
            with open_native_read(self.opener, req, self.timeout) as response:
                raw, status = response.read(8 * 1024 * 1024 + 1), response.status
            if len(raw) > 8 * 1024 * 1024 or status != 200:
                raise ValueError("Native read rejected")
            value = json.loads(raw)
            if not isinstance(value, dict):
                raise ValueError("Native object required")
            return value
        except Exception as error:
            if path=='/nsmf-oam/v1/session-active-inventory':
                from backend.onprem.domain.intents.effect_evidence import capture_native_failure
                capture_native_failure(getattr(self,'failure_sink',None),'smf_inventory_transport',error)
            raise ActuationBlocked("Native session capability or independent inventory is unavailable") from error

    def write(self, identity, rates, *, owner_id, operation_id, expected_version, restore, restore_metadata=None):
        from backend.onprem.storage.core.host_admission import require_remote_writer_unfenced
        require_remote_writer_unfenced()
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        proof = self.capability()
        if (proof.get("verified") is not True or proof.get("selector") != "exact-pdu-session"
                or proof.get("compare_and_swap") is not True):
            raise ActuationBlocked("Exact-session native endpoint is not commissioned")
        payload = {"identity": identity, "ratesKbps": rates, "ownerId": owner_id,
                   "operationId": operation_id, "expectedVersion": expected_version,
                   "phase": "restore" if restore else "apply"}
        if restore:
            payload["restoreMetadata"] = restore_metadata
        req = Request(self.origin + "/nsmf-oam/v1/session-qer-actuation",
            data=json.dumps(payload, allow_nan=False).encode(), method="POST",
            headers={"Content-Type": "application/json"})
        try:
            with self.opener.open(req, timeout=remaining_timeout(self.timeout)) as response:
                raw, status = response.read(65537), response.status
            if len(raw) > 65536 or status != 200:
                raise ValueError("Unaccepted native response")
            value = json.loads(raw)
            if not isinstance(value, dict):
                raise ValueError("Invalid native response")
            return {"accepted": value.get("accepted") is True,
                    "session_key": value.get("session_key")}
        except Exception:
            raise ActuationBlocked("Native session QER outcome requires readback") from None


class KubectlResourceClient:
    """Bounded argv-only Kubernetes IO; no shell, manifest text or credentials in receipts."""
    def __init__(self, *, context, namespace, runner=None, timeout=15, metadata_reader=None):
        if (not context or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,62}", namespace)
                or not 0 < timeout <= 30):
            raise ValueError("Fixed context, namespace and bounded timeout required")
        self.context, self.namespace = context, namespace
        self.runner, self.timeout = runner or subprocess.run, timeout
        self.metadata_reader = metadata_reader
        transport = os.environ.get('CITYVERSE_ONPREM_K8S_POD_READ_TRANSPORT', 'kubectl')
        if transport not in {'kubectl', 'api-https'}:
            raise ValueError('Unsupported trusted Kubernetes metadata read transport')
        if metadata_reader is None and transport == 'api-https':
            from backend.onprem.runtime.sources.kubernetes import KubernetesPodRead
            self.metadata_reader = KubernetesPodRead(context, namespace, capacity=4)

    def call(self, *args, body=None):
        if args and args[0] == 'get' and body is None:
            return self._call_unfenced(*args, body=body)
        from backend.onprem.storage.core.host_admission import host_native_fence
        with host_native_fence(self.context, self.namespace):
            return self._call_unfenced(*args, body=body)

    def resize_writer(self, request, before, *, commission_digest, guard):
        """Ephemeral two-CAS port, minted only by the current resize dispatcher.

        It cannot be persisted or reconstructed for unknown-outcome recovery.
        General Kubernetes writes retain their original uncommissioned guard.
        """
        if request.action != 'resize_nf' or not callable(guard) or not commission_digest:
            raise ActuationBlocked('Exact commissioned resize writer required')
        from backend.onprem.domain.intents.action_contracts import ActionRequest
        request=ActionRequest.from_dict(json.loads(json.dumps(request.to_dict())))
        original=json.loads(json.dumps(before))
        desired=json.loads(json.dumps(request.parameters['resources']))
        sent=0
        version=original['version']
        def write(*args):
            nonlocal sent,version
            from backend.onprem.storage.core.host_admission import host_native_fence
            if sent>=2:
                raise ActuationBlocked('Resize writer already consumed')
            if sent==0:
                expected=('patch','pod',request.target_id,'--type=merge','--patch')
                body=dict(metadata=dict(resourceVersion=version,uid=original['uid'],annotations={
                    'cityverse.io/intent-owner':request.owner_id,
                    'cityverse.io/intent-operation':request.operation_id}))
            else:
                expected=('patch','pod',request.target_id,'--subresource=resize','--type=strategic','--patch')
                body=dict(metadata=dict(resourceVersion=version,uid=original['uid']),
                    spec=dict(containers=[dict(name=request.parameters['container'],resources=desired)]))
            if (tuple(args[:len(expected)])!=expected or len(args)!=len(expected)+3
                    or args[-2:]!=('-o','json') or json.loads(args[len(expected)])!=body):
                raise ActuationBlocked('Resize writer request changed')
            sent+=1  # Any failed/unknown command poisons this ephemeral port.
            try:
                with host_native_fence(self.context,self.namespace,commission_digest=commission_digest):
                    guard()
                    result=self._call_unfenced(*args)
                    metadata=result.get('metadata',{})
                    if metadata.get('uid')!=original['uid'] or not metadata.get('resourceVersion'):
                        raise ActuationBlocked('Resize acknowledgment identity changed')
                    version=metadata['resourceVersion']
                    return result
            except Exception:
                sent=2
                raise
        return write

    def _call_unfenced(self, *args, body=None):
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        timeout=remaining_timeout(self.timeout+2)
        argv = ["kubectl", "--context", self.context, "--namespace", self.namespace,
                f"--request-timeout={min(self.timeout,timeout)}s", *args]
        try:
            if body is None and self.metadata_reader is not None:
                deadline = time.monotonic() + remaining_timeout(timeout)
                if args == ('get', 'pods', '-o', 'json'):
                    return self.metadata_reader.pods(deadline=deadline)
                if (len(args) == 5 and args[:2] == ('get', 'pod') and args[3:] == ('-o', 'json')
                        and re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,252}', args[2])):
                    return self.metadata_reader.pod(args[2], deadline=deadline)
                if (len(args) == 6 and args[:3] == ('get', 'pods', '--field-selector')
                        and args[4:] == ('-o', 'json')
                        and re.fullmatch(r'metadata.name=[a-z0-9][a-z0-9.-]{0,252}', args[3])):
                    # Preserve empty-list semantics for an absent placement target.
                    # The fixed-namespace reader validates TLS, namespace and list
                    # identity; no cache or replacement resourceVersion is made.
                    name = args[3].split('=', 1)[1]
                    value = self.metadata_reader.pods(deadline=deadline)
                    return dict(value, items=[p for p in value['items'] if p['metadata']['name'] == name])
            result = self.runner(argv, input=None if body is None else json.dumps(body),
                capture_output=True, text=True, timeout=remaining_timeout(timeout), check=False)
            if result.returncode:
                raise ValueError("Native Kubernetes call failed")
            return json.loads(result.stdout)
        except Exception:
            raise ActuationBlocked("Bounded Kubernetes request failed") from None

    def cpu_stat(self, pod, container):
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        if any(not isinstance(v, str) or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,252}", v)
               for v in (pod, container)):
            raise ActuationBlocked("Exact Pod and container names required")
        argv = ["kubectl", "--context", self.context, "--namespace", self.namespace,
            f"--request-timeout={min(self.timeout,remaining_timeout(self.timeout+2))}s", "exec", pod, "-c", container, "--", "cat"]
        try:
            result = None
            for path in ("/sys/fs/cgroup/cpu.stat", "/sys/fs/cgroup/cpu/cpu.stat"):
                result = self.runner([*argv, path], capture_output=True, text=True,
                                     timeout=remaining_timeout(self.timeout+2), check=False)
                if result.returncode == 0:
                    break
            if result.returncode or len(result.stdout) > 4096:
                raise ValueError("Bounded cgroup response unavailable")
            values = {}
            for line in result.stdout.splitlines():
                name, value = line.split()
                if name in {"nr_periods", "nr_throttled", "usage_usec"}:
                    values[name] = int(value)
            if not {"nr_periods", "nr_throttled"} <= set(values) or min(values.values()) < 0:
                raise ValueError("Incomplete cgroup counters")
            return values
        except Exception:
            raise ActuationBlocked("Native CPU throttling counters unavailable") from None


class NativeControllerClient:
    """Fixed-origin JSON controller API with a pinned set of routes and bounded responses."""
    read_routes = frozenset({
        "capabilities", "upf/read", "upf/registry", "upf/calibration-read", "nodes/read",
        "qer/inventory", "metrics/memory", "services/read", "applications/read",
        "applications/endpoint-read", "applications/stream-probe", "applications/stream-read",
        "applications/endpoint-bindings/read",
    })
    routes = read_routes | frozenset({
        "upf/deploy", "upf/smf", "upf/assign", "upf/remove", "upf/restore", "upf/prepare-drain",
        "nodes/acquire", "nodes/release", "applications/deploy", "applications/drain",
        "applications/remove", "applications/restore", "applications/endpoint-bindings/set",
        "applications/endpoint-bindings/drain", "applications/endpoint-bindings/restore",
    })

    def __init__(self, origin, *, timeout=10, opener=None):
        parsed = urlsplit(origin)
        if (parsed.scheme not in {"http", "https"} or not parsed.hostname
                or parsed.username or parsed.password or parsed.path not in ("", "/")
                or parsed.query or parsed.fragment or not 0 < timeout <= 30):
            raise ValueError("Fixed controller origin and bounded timeout required")
        self.origin, self.timeout = origin.rstrip("/"), timeout
        self.opener = opener or build_opener(ProxyHandler({}), NoRedirect())

    def call(self, route, payload, *, timeout=None):
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        if route not in self.routes:
            raise ActuationBlocked("Native controller route is outside configured scope")
        if route not in self.read_routes:
            from backend.onprem.storage.core.host_admission import require_remote_writer_unfenced
            require_remote_writer_unfenced()
        req = Request(self.origin + "/cityverse-resource/v1/" + route,
            data=json.dumps(payload, allow_nan=False).encode(), method="POST",
            headers={"Content-Type": "application/json"})
        try:
            request_timeout=self.timeout if timeout is None else min(self.timeout,timeout)
            request_timeout=remaining_timeout(request_timeout)
            if not 0<request_timeout<=30:
                raise ValueError('Bounded timeout required')
            with self.opener.open(req, timeout=request_timeout) as response:
                raw = response.read(1024 * 1024 + 1)
                pending=response.status==202 and route in {'upf/read','applications/read'}
                if (response.status != 200 and not pending) or len(raw) > 1024 * 1024:
                    raise ValueError("Bounded native response rejected")
            value = json.loads(raw)
            if not isinstance(value, dict):
                raise ValueError("Native object required")
            if pending and value.get('readback_pending') is not True:
                raise ValueError('Invalid pending native readback')
            return value
        except Exception as error:
            if route=='upf/registry':
                from backend.onprem.domain.intents.effect_evidence import capture_native_failure
                capture_native_failure(getattr(self,'failure_sink',None),'registry_transport',error)
            # HTTP bodies and exception strings can contain credentials; never propagate them.
            raise ActuationBlocked("Native controller outcome requires readback") from None

    def commissioned(self, subsystem):
        proof = self.call("capabilities", {"subsystem": subsystem})
        if proof.get("verified") is not True or proof.get("compare_and_swap") is not True:
            return {}
        return proof


class FixedOriginUpfControlApi:
    """Concrete authenticated native UPF controller client; templates stay on the controller."""
    state_fields = frozenset({"source", "target_id", "template_id", "version", "exists", "owner_id", "operation_id", "ready",
        "pfcp_associated", "path_verified", "smf_selected", "active_session_keys", "receiver_bytes_by_session",
        "accepting", "node_id", "placement_capacity_verified", "native_upf_id", "native_node_ip", "smf_boot_epoch", "facility_id", "commissioned_facility_id", "recovery_required",
        "admission_handles", "admissions_installed", "bound_session_keys", "bindings_complete",
        "restored", "cleanup_pending", "cleanup_remaining", "restoration_pending",
        "restoration_owner_id", "restoration_operation_id", "admissions_closed", "selection_closed", "existing_baseline_restored", "ownership_scope", "nf_owner_id"})

    def __init__(self, client: 'NativeControllerClient'):
        self.client = client

    def current_registry(self):
        from backend.onprem.domain.intents.action_contracts import RegistrySnapshot, CommissionedUpfObservation, CommissionedUpfSlot, ActiveUpfBinding
        from backend.onprem.domain.intents.action_contracts import UpfEvidenceRoute
        value=self.client.call('upf/registry',{})
        if not isinstance(self.client,NativeControllerClient) or value.get('schema')!='cityverse.commissioned-upfs/v1':
            raise ActuationBlocked('Authenticated current UPF registry required')
        try:
            observations=[]
            for raw in value['observations']:
                slot=dict(raw['slot'])
                if slot.get('evidence_route'):slot['evidence_route']=UpfEvidenceRoute(**slot['evidence_route'])
                observations.append(CommissionedUpfObservation(CommissionedUpfSlot(**slot),raw['state'],
                    ActiveUpfBinding(**raw['binding']) if raw['binding'] else None,
                    raw['inflight_pod_uid'],raw['native_registered']))
            result=RegistrySnapshot(tuple(observations),value['observed_at'],value['maximum_age_seconds'])
            result.require_fresh(time.time())
            if result.revision!=value['revision']:raise ValueError()
            return result
        except (KeyError,TypeError,ValueError):
            raise ActuationBlocked('Complete current UPF registry response unavailable') from None

    def calibration_placement(self,target_id):
        return self.client.call('upf/calibration-read',{'target_id':target_id})

    def capabilities(self):
        proof = self.client.commissioned("upf")
        flags = {name: proof.get(name) is True for name in (*UPF_ACTIONS, "session_migration")}
        if proof.get('source') == 'native-upf-controller':
            flags['source'] = proof['source']
        return flags

    def inspect(self, target_id):
        deadline=time.monotonic()+30
        while True:
            remaining=deadline-time.monotonic()
            if remaining<=0:
                raise ActuationBlocked('Native UPF readback pending; bounded deadline elapsed')
            kwargs={'timeout':min(5,remaining)} if isinstance(self.client,NativeControllerClient) else {}
            value=self.client.call('upf/read',{'target_id':target_id},**kwargs)
            if value.get('readback_pending') is not True:
                stamp=value.get('observed_at')
                if (value.get('source')!='native-upf-controller' or value.get('target_id')!=target_id
                        or type(stamp) not in (int,float) or not is_fresh(stamp, time.time(), NO_SKEW_WINDOW)
                        or type(value.get('journal_revision')) is not int or value['journal_revision']<0
                        or not value.get('version')
                        or (value.get('exists') is True and not value.get('pod_uid'))
                        or ((value.get('pfcp_associated') is True or value.get('path_verified') is True) and not value.get('kernel_epoch'))):
                    raise ActuationBlocked('Fresh current native UPF readback required')
                fields=self.state_fields|{'observed_at','journal_revision','pod_uid','kernel_epoch'}
                return {k:v for k,v in value.items() if k in fields}
            if value.get('target_id')!=target_id:
                raise ActuationBlocked('Native UPF readback target changed')
            time.sleep(min(.1,max(0,deadline-time.monotonic())))

    def deploy(self, target_id, *, template_id, node_id, **authority):
        return self.client.call("upf/deploy", {"target_id": target_id, "template_id": template_id,
                                              "node_id": node_id, **authority})

    def configure_smf(self, target_id, *, accepting, **authority):
        return self.client.call("upf/smf", {"target_id": target_id, "accepting": accepting, **authority})

    def prepare_drain(self,target_id,**authority):
        return self.client.call('upf/prepare-drain',{'target_id':target_id,**authority})

    def assign(self, target_id, session_keys, *, mode, pending_admissions=(), **authority):
        return self.client.call("upf/assign", {"target_id": target_id, "session_keys": session_keys,
                                              "mode": mode, "pending_admissions": pending_admissions, **authority})

    def remove(self, target_id, **authority):
        return self.client.call("upf/remove", {"target_id": target_id, **authority})

    def restore(self, target_id, before, **authority):
        return self.client.call("upf/restore", {"target_id": target_id, "before": before, **authority})


class FixedOriginNodeApi:
    """Concrete node supplier interface, covering provider creation and Kubernetes admission proof."""
    state_fields = frozenset({"source", "target_id", "version", "exists", "owner_id", "operation_id", "ready",
        "network_verified", "allocatable_verified", "additional_physical_capacity",
        "physical_capacity_available", "budget_available", "workload_count", "active_session_keys"})

    def __init__(self, client: 'NativeControllerClient'):
        self.client = client

    def capabilities(self):
        proof = self.client.commissioned("nodes")
        return {"provision_node": proof.get("provision_node") is True}

    def inspect(self, target_id):
        value = self.client.call("nodes/read", {"target_id": target_id})
        return {k: v for k, v in value.items() if k in self.state_fields}

    def acquire(self, target_id, *, pool_id, **authority):
        return self.client.call("nodes/acquire", {"target_id": target_id, "pool_id": pool_id, **authority})

    def release(self, target_id, **authority):
        return self.client.call("nodes/release", {"target_id": target_id, **authority})



from urllib.error import HTTPError
from urllib.parse import quote
from backend.onprem.domain.intents.contracts import required
from backend.onprem.domain.intents.admission_contracts import AdmissionBlocked, AdmissionIdentity, AdmissionRequestNotSent, NativeAdmissionState

class FixedOriginSmfAdmissionApi:
    prefix='/nsmf-oam/v1/session-admissions'

    def __init__(self,origin,*,timeout=5,opener=None,mutation_guard=None,
                 commissioned_writer_fence=None):
        parsed=urlsplit(origin)
        if (parsed.scheme not in {'http','https'} or not parsed.hostname or parsed.username or parsed.password
                or parsed.path not in {'','/'} or parsed.query or parsed.fragment or not 0 < timeout <= 10):
            raise AdmissionBlocked('Fixed SMF origin and bounded timeout required')
        self.origin,self.timeout=origin.rstrip('/'),timeout
        self.opener=opener or build_opener(ProxyHandler({}),NoRedirect())
        self.mutation_guard = mutation_guard
        self.commissioned_writer_fence = commissioned_writer_fence

    def _call(self,method,path,payload=None,*,missing_ok=False):
        from contextlib import ExitStack
        if method != 'GET' and self.commissioned_writer_fence is None:
            from backend.onprem.storage.core.host_admission import require_remote_writer_unfenced
            require_remote_writer_unfenced()
        request=Request(self.origin+path,data=json.dumps(payload,allow_nan=False).encode() if payload is not None else None,
                        method=method,headers={'Content-Type':'application/json'})
        with ExitStack() as stack:
            return self._send(request, method, path, payload, missing_ok, stack)

    def _send(self, request, method, path, payload, missing_ok, stack):
        try:
            if method != 'GET' and self.commissioned_writer_fence is not None:
                try:
                    if not callable(self.mutation_guard):
                        raise ValueError('Commissioned write requires exact dispatch guard')
                    stack.enter_context(self.commissioned_writer_fence())
                except Exception:
                    raise AdmissionRequestNotSent(request) from None
            if method != 'GET' and self.mutation_guard is not None:
                try:
                    self.mutation_guard(method, path, payload)
                except Exception:
                    raise AdmissionRequestNotSent(request) from None
            with self.opener.open(request,timeout=self.timeout) as response:
                body=response.read(256_001)
                if response.status not in {200,201} or len(body)>256_000:
                    raise ValueError
            return NativeAdmissionState.from_native(json.loads(body))
        except AdmissionRequestNotSent as error:
            if error.matches(request):raise
            raise AdmissionBlocked('Native admission outcome requires readback') from None
        except HTTPError as error:
            if missing_ok and error.code==404:
                return None
            raise AdmissionBlocked('Native admission outcome requires readback') from None
        except Exception:
            raise AdmissionBlocked('Native admission outcome requires readback') from None

    def inspect(self,nonce):
        AdmissionIdentity('validation','validation',1,nonce)
        return self._call('GET',self.prefix+'/'+quote(nonce,safe=''),missing_ok=True)

    def register(self,admission,operation_id,expected_version):
        return self._call('POST',self.prefix,admission.to_native_request(operation_id,expected_version))

    def release(self,nonce,owner_id,operation_id,expected_version):
        AdmissionIdentity('validation','validation',1,nonce)
        for name,value in (('owner_id',owner_id),('operation_id',operation_id),('expected_version',expected_version)):
            required(value,name)
        return self._call('POST',self.prefix+'/'+quote(nonce,safe='')+'/release',{'ownerId':owner_id,'operationId':operation_id,'expectedVersion':expected_version})

