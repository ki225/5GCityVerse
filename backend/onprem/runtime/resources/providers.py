"""intent providers responsibilities."""
from backend.onprem.core.time_codec import EVIDENCE_WINDOW, is_fresh
from backend.onprem.domain.intents.action_contracts import UPF_ACTIONS, SessionQerApi, UpfControlApi
from backend.onprem.runtime.resources.clients import KubectlResourceClient
from backend.onprem.domain.intents.action_contracts import QER_IDENTITY_FIELDS
from backend.onprem.domain.intents.action_contracts import Capability
from backend.onprem.core.errors import ActuationBlocked
import time
from copy import deepcopy
import json
from backend.onprem.domain.evidence.measurements import _ambr_qer
from backend.onprem.domain.evidence.measurements import session_qer_identity_preserved
from backend.onprem.domain.intents.contracts import spaced_json_digest as _version
from backend.onprem.domain.capacity.pod_requests import _cpu_millis
from backend.onprem.domain.capacity.pod_requests import _memory_bytes

class ApplicationPlacementProvider:
    actions = ('place_application', 'drain_application', 'remove_application')
    state_fields = frozenset({'source', 'target_id', 'version', 'exists', 'ready', 'owner_id', 'operation_id',
        'node_id', 'template_id', 'placement_capacity_verified', 'active_connections', 'endpoint_references',
        'endpoint_verified', 'pod_uid', 'accepting', 'binding_version', 'container_id', 'endpoint_revision',
        'activity_ref', 'observed_at', 'readback_pending', 'cleanup_pending'})

    def __init__(self, controller, *, templates):
        self.api = controller
        self.templates = frozenset(templates)

    def capabilities(self):
        proof = self.api.capabilities()
        return tuple(Capability(a, 'configured' if proof.get(a) is True and self.templates else 'not_configured')
                     for a in self.actions)

    def inspect(self, request):
        value = self.api.inspect(request.target_id)
        if (value.get('source') != 'native-application-controller' or not value.get('version')
                or value.get('target_id') != request.target_id):
            raise ActuationBlocked('Independent application state unavailable')
        return {k: v for k, v in value.items() if k in self.state_fields}

    def preflight(self, request, before):
        if before.get('owner_id') not in (None, request.owner_id):
            raise ActuationBlocked('Application belongs to another intent')
        if request.action == 'place_application':
            if before.get('exists') is not False:
                raise ActuationBlocked('Application creation requires an absent native instance')
            if (request.parameters.get('template_id') not in self.templates
                    or not request.parameters.get('node_id')
                    or before.get('placement_capacity_verified') is not True):
                raise ActuationBlocked('Approved application template and capacity proof required')
        elif request.action == 'drain_application':
            if before.get('exists') is not True or before.get('owner_id') != request.owner_id:
                raise ActuationBlocked('Drain requires an owned application instance')
        else:
            if before.get('exists') is not True or before.get('owner_id') != request.owner_id:
                raise ActuationBlocked('Removal requires an owned application instance')
            if before.get('active_connections') != 0 or before.get('endpoint_references') != 0:
                raise ActuationBlocked('Application still carries traffic or endpoint references')
            if before.get('accepting') is not False:
                raise ActuationBlocked('Application binding admissions must close before removal')
        return {'version': before['version'], 'owner_checked': True}

    def mutate(self, request, before):
        self.preflight(request, before)
        kwargs = dict(owner_id=request.owner_id, operation_id=request.operation_id,
                      expected_version=before['version'])
        if request.action == 'place_application':
            self.api.deploy(request.target_id, template_id=request.parameters['template_id'],
                            node_id=request.parameters['node_id'], **kwargs)
        elif request.action == 'drain_application':
            self.api.drain(request.target_id, **kwargs)
        else:
            self.api.remove(request.target_id, **kwargs)
        return {'phase': 'native_request_complete'}

    def observe(self, request, mutation):
        return self.inspect(request)

    def confirmed(self, request, observed):
        if observed.get('owner_id') != request.owner_id or observed.get('operation_id') != request.operation_id:
            return False
        if observed.get('readback_pending') is True:
            return False
        if request.action == 'drain_application':
            return observed.get('exists') is True and observed.get('accepting') is False
        if request.action == 'remove_application':
            return (observed.get('exists') is False and observed.get('active_connections') == 0
                    and observed.get('endpoint_references') == 0)
        return (observed.get('exists') is True and observed.get('ready') is True
                and observed.get('endpoint_verified') is True and bool(observed.get('pod_uid'))
                and observed.get('node_id') == request.parameters['node_id']
                and observed.get('template_id') == request.parameters['template_id'])

    def restore(self, request, before, installed):
        actual = self.inspect(request)
        if actual.get('owner_id') != request.owner_id or actual.get('operation_id') != request.operation_id:
            raise ActuationBlocked('Application operation owner changed')
        if before.get('exists') is False and actual.get('exists') is True:
            if actual.get('active_connections') != 0 or actual.get('endpoint_references') != 0:
                raise ActuationBlocked('Application must drain connections and endpoints before restoration')
        self.api.restore(request.target_id, before, owner_id=request.owner_id,
                         operation_id=request.operation_id, expected_version=actual['version'])
        return self.restoration_state(request, before, installed)

    def restoration_state(self, request, before, installed):
        """Independently inspect compensation; never reissue its native command."""
        actual = self.inspect(request)
        fields = ('exists', 'node_id', 'template_id', 'owner_id', 'operation_id')
        owners = (request.owner_id,) if before.get('exists') is False and actual.get('exists') is True else (request.owner_id, before.get('owner_id'))
        operations = (request.operation_id,) if before.get('exists') is False and actual.get('exists') is True else (request.operation_id, before.get('operation_id'))
        if actual.get('owner_id') not in owners or actual.get('operation_id') not in operations:
            return {'restored': False, 'pending': False, 'source': 'native-application-controller',
                    'reason': 'Application native ownership changed'}
        if actual.get('exists') is True:
            expected_uid = before.get('pod_uid') if before.get('exists') is True else installed.get('pod_uid')
            if expected_uid is not None and actual.get('pod_uid') != expected_uid:
                return {'restored': False, 'pending': False, 'source': 'native-application-controller',
                        'reason': 'Application native ownership or incarnation changed'}
        if actual.get('readback_pending') is True or actual.get('cleanup_pending') is True:
            return {'restored': False, 'pending': True, 'source': 'native-application-controller'}
        native_ok = (actual.get('active_connections') == 0 and actual.get('endpoint_references') == 0
                     and actual.get('pod_uid') is None and actual.get('endpoint_verified') is False
                     if before.get('exists') is False else
                     all(actual.get(k) == before.get(k) for k in ('pod_uid', 'container_id', 'ready', 'endpoint_revision', 'accepting')))
        return {'restored': native_ok and all(actual.get(k) == before.get(k) for k in fields),
                'pending': False, 'source': 'native-application-controller'}


class SessionQerProvider:
    """All selected sessions, no holdout. Never downgrade an exact selector to SUPI-only."""
    identity_fields = QER_IDENTITY_FIELDS

    def __init__(self, api: 'SessionQerApi', *, clock=time.time):
        self.api, self.clock = api, clock

    def capabilities(self):
        proof = self.api.capability()
        status = ("configured" if proof.get("verified") is True
                  and proof.get("selector") == "exact-pdu-session"
                  and proof.get("compare_and_swap") is True else "not_configured")
        return (Capability("update_qos", status,
                           "Exact session selector, ownership and version CAS must be commissioned"),)

    def _inventory(self, request, keys=None, *, with_stamp=False,include_native_metadata=False):
        keys = request.session_keys if keys is None else keys
        value = self.api.inventory(keys)
        rows = value.get("sessions", [])
        stamp = value.get("observed_at")
        if (value.get("source") != "native-upf-qer" or type(stamp) not in (int, float)
                or not is_fresh(stamp, self.clock(), EVIDENCE_WINDOW)
                or not isinstance(rows, list) or not rows
                or len(rows) != len(keys)):
            raise ActuationBlocked("Fresh complete native session inventory is required")
        mapped = {r.get("session_key"): r for r in rows}
        if set(mapped) != set(keys) or len(mapped) != len(rows):
            raise ActuationBlocked("Native inventory does not match exact session cohort")
        for key, row in mapped.items():
            if any(row.get(f) is None or row.get(f) == "" for f in self.identity_fields):
                raise ActuationBlocked("Native session identity is incomplete")
            decoded = json.loads(key)
            if (not isinstance(decoded, list) or len(decoded) != 4
                    or decoded[0] != row["networkScope"] or decoded[1] != row["supi"] or str(decoded[2]) != str(row["sessionId"])
                    or str(decoded[3]) != str(row["establishedEpoch"])
                    or not row.get("version")):
                raise ActuationBlocked("Native session identity differs from requested key")
            qers = row.get("qers")
            if (not isinstance(qers, list) or not qers
                    or any(not isinstance(q, dict) or type(q.get("id")) is not int
                           or not q.get("pdrIds") or not isinstance(q.get("mbrKbps"), dict)
                           for q in qers)
                    or len({q["id"] for q in qers}) != len(qers)):
                raise ActuationBlocked("Native QER/PDR inventory is incomplete")
            _ambr_qer(qers)
        allowed = {*self.identity_fields, "version", "owner_id", "operation_id", "qers",
                   "authorizedRatesKbps", "sessionRuleId"}
        if include_native_metadata:
            allowed.update(('upf_id','upf_node_ip','smf_boot_epoch','created_at'))
        clean = {key: {f: deepcopy(v) for f, v in row.items() if f in allowed}
                 for key, row in mapped.items()}
        return (clean, stamp) if with_stamp else clean

    def current_policy(self,session_keys):
        """Read exact native policies; this creates no command or rate proposal."""
        from types import SimpleNamespace
        keys=tuple(session_keys)
        if not keys or len(set(keys))!=len(keys):
            raise ActuationBlocked('Unique nonempty exact session policy keys are required')
        rows,stamp=self._inventory(SimpleNamespace(session_keys=keys),with_stamp=True,include_native_metadata=True)
        original_fields={*self.identity_fields,'version','owner_id','operation_id','qers',
                         'authorizedRatesKbps','sessionRuleId'}
        versions={key:_version({key:{k:v for k,v in row.items() if k in original_fields}}) for key,row in rows.items()}
        return {'source':'native-upf-qer','sessions':rows,'observed_at':stamp,'version':_version(rows),
            'session_versions':versions}

    def inspect(self, request):
        rows, stamp = self._inventory(request, with_stamp=True)
        return {"version": _version(rows), "sessions": rows, "observed_at": stamp}

    def preflight(self, request, before):
        if not request.session_keys:
            raise ActuationBlocked("QoS operation requires sessions")
        rates = request.parameters.get("rates_by_session")
        if rates is None:
            rates = {k: request.parameters.get("rates_kbps") for k in request.session_keys}
        if not isinstance(rates, dict) or set(rates) != set(request.session_keys):
            raise ActuationBlocked("Rate allocation must cover all selected sessions")
        for rate in rates.values():
            if (not isinstance(rate, dict) or set(rate) != {"ul", "dl"}
                    or any(type(v) is not int or not 1 <= v <= 500_000 for v in rate.values())):
                raise ActuationBlocked("QoS rates exceed commissioned range")
        for key, row in before["sessions"].items():
            if "authorizedRatesKbps" in row or "sessionRuleId" in row:
                ceiling = row.get("authorizedRatesKbps")
                if (not row.get("sessionRuleId") or not isinstance(ceiling, dict)
                        or any(type(ceiling.get(d)) is not int or rates[key][d] > ceiling[d]
                               for d in ("ul", "dl"))):
                    raise ActuationBlocked("QoS rates lack effective session authorization")
        if request.parameters.get("flow_ids"):
            raise ActuationBlocked("unsupported_granularity: session AMBR cannot isolate QoS flows")
        if any(r.get("owner_id") not in (None, "", request.owner_id)
               for r in before["sessions"].values()):
            raise ActuationBlocked("Session has a different effective policy owner")
        return {"target_count": len(rates), "rates": deepcopy(rates)}

    def mutate(self, request, before, *, writer=None):
        write = writer or self.api.write
        rates = self.preflight(request, before)["rates"]
        attempted = []
        for key in request.session_keys:
            current = self._inventory(request, (key,))[key]
            old = before["sessions"][key]
            if current != old:
                raise ActuationBlocked("Session changed before QER write")
            reply = write({f: old[f] for f in self.identity_fields}, rates[key],
                owner_id=request.owner_id, operation_id=request.operation_id,
                expected_version=old["version"], restore=False)
            attempted.append(key)
            if reply.get("accepted") is not True or reply.get("session_key") != key:
                raise ActuationBlocked("SMF did not acknowledge the exact session")
        return {"attempted_session_keys": attempted}

    def observe(self, request, mutation):
        return self.inspect(request)

    def confirmed(self, request, observed):
        rates = self.preflight(request, observed)["rates"]
        return all(r.get("owner_id") == request.owner_id
                   and r.get("operation_id") == request.operation_id
                   and _ambr_qer(r["qers"])["mbrKbps"] == rates[key]
                   for key, r in observed["sessions"].items())

    def identity_preserved(self, before, after):
        return session_qer_identity_preserved(before, after, identity_fields=self.identity_fields)

    def restoration_state(self, request, before, installed):
        """Pure exact-session readback after an uncertain restoration response."""
        actual=self._inventory(request)
        restored=all(all(actual[k].get(f)==row.get(f) for f in self.identity_fields)
            and actual[k]['qers']==row['qers']
            and actual[k].get('owner_id')==row.get('owner_id')
            and actual[k].get('operation_id')==row.get('operation_id')
            for k,row in before['sessions'].items())
        return {'restored':restored,'source':'native-upf-qer','version':_version(actual)}

    def restore(self, request, before, installed):
        current = self._inventory(request)
        rates = self.preflight(request, before)["rates"]
        if not self.identity_preserved(before, {"sessions": current}):
            raise ActuationBlocked("Native QER/PDR topology changed; compensation blocked")
        for key in reversed(request.session_keys):
            old, now = before["sessions"][key], current[key]
            if all(now.get(f) == old.get(f) for f in self.identity_fields) is False:
                raise ActuationBlocked("Session identity changed; refusing compensation")
            if {k: v for k, v in now.items() if k != "version"} == {k: v for k, v in old.items() if k != "version"}:
                continue
            if (now.get("owner_id") != request.owner_id or now.get("operation_id") != request.operation_id
                    or _ambr_qer(now["qers"])["mbrKbps"] not in
                       (rates[key], _ambr_qer(old["qers"])["mbrKbps"])):
                raise ActuationBlocked("Foreign policy must not be overwritten during compensation")
            self.api.write({f: old[f] for f in self.identity_fields},
                _ambr_qer(old["qers"])["mbrKbps"], owner_id=request.owner_id,
                operation_id=request.operation_id, expected_version=now["version"], restore=True,
                restore_metadata={"owner_id": old.get("owner_id"), "operation_id": old.get("operation_id")})
        actual = self._inventory(request)
        restored = all(all(actual[k].get(f) == row.get(f) for f in self.identity_fields)
                       and actual[k]["qers"] == row["qers"]
                       and actual[k].get("owner_id") == row.get("owner_id")
                       and actual[k].get("operation_id") == row.get("operation_id")
                       for k, row in before["sessions"].items())
        return {"restored": restored, "source": "native-upf-qer", "version": _version(actual)}


class KubernetesResourceProvider:
    """In-place Pod resize only. Rolling replacements need a separately tested continuity path."""
    owner_annotation = "cityverse.io/intent-owner"
    operation_annotation = "cityverse.io/intent-operation"

    def __init__(self, client: 'KubectlResourceClient', *, pod_allowlist, in_place_resize=False,
                 memory_reader=None, service_reader=None):
        self.client, self.pods = client, frozenset(pod_allowlist)
        self.in_place_resize, self.memory_reader = in_place_resize, memory_reader
        self.service_reader = service_reader
        self.calibration_guard = None

    def capabilities(self):
        return (Capability("resize_nf", "configured" if self.in_place_resize and self.pods
                           and self.memory_reader and self.service_reader else "not_configured",
                           "Requires in-place resize, measured memory and service inventory"),)

    def inspect(self, request):
        if request.target_id not in self.pods:
            raise ActuationBlocked("NF Pod is outside commissioned scope")
        pod = self.client.call("get", "pod", request.target_id, "-o", "json")
        meta, spec = pod["metadata"], pod["spec"]
        status = pod.get("status", {})
        return {"version": meta["resourceVersion"], "uid": meta["uid"],
                "owner_id": meta.get("annotations", {}).get(self.owner_annotation),
                "operation_id": meta.get("annotations", {}).get(self.operation_annotation),
                "node": spec.get("nodeName"), "containers": [
                    {k: deepcopy(c[k]) for k in ("name", "resources", "resizePolicy") if k in c}
                    for c in spec["containers"]],
                "status": {"conditions": [{k: c.get(k) for k in ("type", "status")}
                                          for c in status.get("conditions", [])],
                    "containerStatuses": [{k: deepcopy(c[k]) for k in
                        ("name", "ready", "resources", "restartCount", "containerID") if k in c}
                        for c in status.get("containerStatuses", [])]}}

    def preflight(self, request, before):
        if not self.in_place_resize or not self.memory_reader or not self.service_reader:
            raise ActuationBlocked("Native in-place resize and observations are not configured")
        if self.calibration_guard is not None:
            self.calibration_guard(request,before)
        if before.get("owner_id") not in (None, request.owner_id):
            raise ActuationBlocked("NF has a foreign effective owner")
        container = request.parameters.get("container")
        candidates = [c for c in before["containers"] if c["name"] == container]
        if len(candidates) != 1 or not before.get("node"):
            raise ActuationBlocked("Resize requires an exact running NF container")
        old = candidates[0]
        policies = {p.get("resourceName"): p.get("restartPolicy") for p in old.get("resizePolicy", [])}
        resources = request.parameters.get("resources", {})
        if set(resources) != {"requests", "limits"}:
            raise ActuationBlocked("Explicit CPU/memory requests and limits are required")
        for category in ("requests", "limits"):
            if set(resources[category]) != {"cpu", "memory"}:
                raise ActuationBlocked("Only CPU and memory resize is supported")
            if _cpu_millis(resources[category]["cpu"]) <= 0 or _memory_bytes(resources[category]["memory"]) <= 0:
                raise ActuationBlocked("Resource quantities must be positive")
        previous_resources = old.get("resources", {})
        memory_changed = any(_memory_bytes(resources[c]["memory"]) !=
            _memory_bytes(previous_resources.get(c, {}).get("memory", "0")) for c in ("requests", "limits"))
        cpu_changed = any(_cpu_millis(resources[c]["cpu"]) !=
            _cpu_millis(previous_resources.get(c, {}).get("cpu", "0")) for c in ("requests", "limits"))
        if memory_changed and policies.get("memory") != "NotRequired":
            raise ActuationBlocked("Memory resize continuity has not been commissioned")
        if cpu_changed and policies.get("cpu", "NotRequired") != "NotRequired":
            raise ActuationBlocked("CPU resize would restart the container")
        if (_cpu_millis(resources["requests"]["cpu"]) > _cpu_millis(resources["limits"]["cpu"])
                or _memory_bytes(resources["requests"]["memory"]) > _memory_bytes(resources["limits"]["memory"])):
            raise ActuationBlocked("Requests exceed limits")
        memory = self.memory_reader(request.target_id, container)
        if memory.get("fresh") is not True or memory.get("uid") != before["uid"]:
            raise ActuationBlocked("Fresh exact-Pod memory observation required")
        if _memory_bytes(resources["limits"]["memory"]) < memory["working_set_bytes"]:
            raise ActuationBlocked("RAM shrink would exceed current working set")
        impacted = set(self.service_reader(request.target_id))
        if set(request.parameters.get("impacted_service_ids", ())) != impacted:
            raise ActuationBlocked("Shared NF service impact scope is incomplete")
        node = self.client.call("get", "node", before["node"], "-o", "json")
        if not any(c.get("status") == "True" and c.get("type") == "Ready"
                   for c in node.get("status", {}).get("conditions", [])):
            raise ActuationBlocked("Node is not Ready")
        if any(c.get("status") == "True" and c.get("type") in {"MemoryPressure", "DiskPressure", "PIDPressure"}
               for c in node.get("status", {}).get("conditions", [])):
            raise ActuationBlocked("Node is under resource pressure")
        pods = self.client.call("get", "pods", "--all-namespaces",
                                "--field-selector", "spec.nodeName=" + before["node"], "-o", "json")
        allocated_cpu = allocated_memory = 0
        for pod in pods.get("items", []):
            if pod.get("status", {}).get("phase") in {"Succeeded", "Failed"}:
                continue
            pod_spec = pod.get("spec", {})
            # Conservatively include all init requests, including restartable sidecars.
            for row in pod_spec.get("containers", []) + pod_spec.get("initContainers", []):
                used = row.get("resources", {}).get("requests", {})
                allocated_cpu += _cpu_millis(used.get("cpu", "0"))
                allocated_memory += _memory_bytes(used.get("memory", "0"))
            overhead = pod_spec.get("overhead", {})
            allocated_cpu += _cpu_millis(overhead.get("cpu", "0"))
            allocated_memory += _memory_bytes(overhead.get("memory", "0"))
        previous = old.get("resources", {}).get("requests", {})
        total = node["status"]["allocatable"]
        if (allocated_cpu - _cpu_millis(previous.get("cpu", "0"))
                + _cpu_millis(resources["requests"]["cpu"]) > _cpu_millis(total["cpu"])
                or allocated_memory - _memory_bytes(previous.get("memory", "0"))
                + _memory_bytes(resources["requests"]["memory"]) > _memory_bytes(total["memory"])):
            raise ActuationBlocked("Node has insufficient allocatable capacity")
        return {"uid": before["uid"], "impacted_service_ids": sorted(impacted), "capacity_checked": True}

    def _resize(self, request, current, resources, *, writer=None):
        patch = {"metadata": {"resourceVersion": current["version"], "uid": current["uid"]},
                 "spec": {"containers": [{"name": request.parameters["container"], "resources": resources}]}}
        return (writer or self.client.call)("patch", "pod", request.target_id, "--subresource=resize",
            "--type=strategic", "--patch", json.dumps(patch), "-o", "json")

    def mutate(self, request, before, *, before_dispatch=None):
        self.preflight(request, before)
        return self._mutate_preflighted(request, before, before_dispatch=before_dispatch)

    def _mutate_preflighted(self, request, before, *, before_dispatch=None):
        current = self.inspect(request)
        if current != before:
            raise ActuationBlocked("Pod changed before resize")
        writer = self.client.call
        if before_dispatch is not None:
            # Full native preflight precedes the durable send CAS. Re-running
            # full-city qualification after CAS would correctly see this own
            # unknown action and block. Native UID/RV CAS still fences writes.
            dispatched_writer=before_dispatch(request, deepcopy(current))
            if not callable(dispatched_writer):
                raise ActuationBlocked('Exact resize dispatch writer required')
            writer=dispatched_writer
        patch = {"metadata": {"resourceVersion": before["version"], "uid": before["uid"],
                 "annotations": {self.owner_annotation: request.owner_id,
                                 self.operation_annotation: request.operation_id}}}
        tagged = writer("patch", "pod", request.target_id, "--type=merge", "--patch", json.dumps(patch), "-o", "json")
        owned = self.inspect(request)
        metadata = tagged.get('metadata', {})
        expected = deepcopy(before)
        expected.update(version=metadata.get('resourceVersion'),owner_id=request.owner_id,
                        operation_id=request.operation_id)
        if (metadata.get('uid') != before['uid'] or not expected['version']
                or owned != expected):
            raise ActuationBlocked('Pod identity changed after resize ownership CAS')
        self._resize(request, owned, request.parameters["resources"],writer=writer)
        return {"uid": before["uid"]}

    def observe(self, request, mutation):
        return self.inspect(request)

    def confirmed(self, request, observed):
        if observed.get("owner_id") != request.owner_id or observed.get("operation_id") != request.operation_id:
            return False
        name = request.parameters["container"]
        desired = request.parameters["resources"]
        native = next((c for c in observed["containers"] if c["name"] == name), {})
        status = next((c for c in observed.get("status", {}).get("containerStatuses", []) if c["name"] == name), {})
        actual = status.get("resources")
        return (native.get("resources") == desired and actual == desired
                and status.get("ready") is True
                and not any(c.get("status") == "True" and c.get("type", "").startswith("PodResize")
                            for c in observed.get("status", {}).get("conditions", [])))

    def identity_preserved(self, before, after):
        if before["uid"] != after["uid"] or before["node"] != after["node"]:
            return False
        def incarnations(value):
            rows = value.get('status', {}).get('containerStatuses', [])
            if not rows or any(not isinstance(row.get('name'), str) or not row['name']
                    or type(row.get('restartCount')) is not int or row['restartCount'] < 0
                    or not isinstance(row.get('containerID'), str) or not row['containerID']
                    for row in rows):
                return None
            result = {row['name']: (row['restartCount'], row['containerID']) for row in rows}
            return result if len(result) == len(rows) else None
        original = incarnations(before)
        return original is not None and original == incarnations(after)

    def restore(self, request, before, installed):
        current = self.inspect(request)
        name = request.parameters["container"]
        old = next(c for c in before["containers"] if c["name"] == name)["resources"]
        native = next(c for c in current["containers"] if c["name"] == name)["resources"]
        runtime = next((s for s in current.get("status", {}).get("containerStatuses", []) if s["name"] == name), {})
        if (current["uid"] == before["uid"] and current.get("owner_id") == before.get("owner_id")
                and current.get("operation_id") == before.get("operation_id")
                and native == old and runtime.get("resources") == old and runtime.get("ready") is True):
            return {"restored": True, "source": "kubernetes-pod-runtime"}
        if (current["uid"] != before["uid"] or current.get("owner_id") != request.owner_id
                or current.get("operation_id") != request.operation_id):
            raise ActuationBlocked("Pod ownership changed; compensation blocked")
        if native not in (old, request.parameters["resources"]):
            raise ActuationBlocked("Pod resources were changed by another operator")
        memory = self.memory_reader(request.target_id, name)
        if (memory.get("fresh") is not True or memory.get("uid") != before["uid"]
                or memory["working_set_bytes"] > _memory_bytes(old["limits"]["memory"])):
            raise ActuationBlocked("Rollback RAM would be unsafe")
        self._resize(request, current, old)
        actual = self.inspect(request)
        statuses = actual.get("status", {}).get("containerStatuses", [])
        runtime = next((s for s in statuses if s["name"] == name), {})
        restored = next(c for c in actual["containers"] if c["name"] == name)["resources"] == old
        restored = restored and runtime.get("resources") == old and runtime.get("ready") is True
        if restored:
            patch = {"metadata": {"resourceVersion": actual["version"], "uid": actual["uid"],
                "annotations": {self.owner_annotation: before.get("owner_id"),
                                self.operation_annotation: before.get("operation_id")}}}
            self.client.call("patch", "pod", request.target_id, "--type=merge", "--patch", json.dumps(patch), "-o", "json")
        return {"restored": restored, "source": "kubernetes-pod-runtime"}


    def restoration_state(self, request, before, installed):
        """Independently read a completed resize rollback without native writes."""
        current = self.inspect(request)
        name = request.parameters['container']
        old = next(c for c in before['containers'] if c['name'] == name)['resources']
        native = next((c for c in current['containers'] if c['name'] == name), {})
        runtime = next((c for c in current.get('status', {}).get('containerStatuses', []) if c['name'] == name), {})
        restored = (self.identity_preserved(before, current)
            and current.get('owner_id') == before.get('owner_id')
            and current.get('operation_id') == before.get('operation_id')
            and native.get('resources') == old and runtime.get('resources') == old
            and runtime.get('ready') is True
            and not any(c.get('status') == 'True' and c.get('type', '').startswith('PodResize')
                        for c in current.get('status', {}).get('conditions', [])))
        return {'restored': restored, 'source': 'kubernetes-pod-runtime'}


class UpfLifecycleProvider:
    """Deploy/path/SMF/assignment/drain state machine, never a blind replica increment."""
    actions = UPF_ACTIONS

    def __init__(self, api: 'UpfControlApi', *, templates):
        self.api, self.templates = api, frozenset(templates)
        self.calibration_guard = None

    def capabilities(self):
        proof = self.api.capabilities()
        return tuple(Capability(a, "configured" if proof.get(a) is True else "not_configured",
            "Requires commissioned PFCP, SMF selection and native session inventory") for a in self.actions)

    def inspect(self, request):
        value = self.api.inspect(request.target_id)
        if (not value.get("version") or value.get("source") != "native-upf-controller"
                or value.get("target_id") != request.target_id):
            raise ActuationBlocked("Native UPF state unavailable")
        return value

    def preflight(self, request, before):
        if before.get("owner_id") not in (None, request.owner_id):
            raise ActuationBlocked("UPF belongs to another intent")
        if request.action in {"add_upf", "place_nf"}:
            if 'facility_id' in request.parameters:
                facility = request.parameters['facility_id']
                if not isinstance(facility, str) or not facility or before.get('commissioned_facility_id') != facility:
                    raise ActuationBlocked('Selected UPF facility differs from the commissioned Pod template')
            if self.calibration_guard is not None:
                self.calibration_guard(request,before)
            if before.get("exists") is True and before.get("operation_id") != request.operation_id:
                raise ActuationBlocked("UPF creation cannot overwrite an existing instance")
            if (request.parameters.get("template_id") not in self.templates
                    or not request.parameters.get("node_id")
                    or before.get("placement_capacity_verified") is not True):
                raise ActuationBlocked("Commissioned template and verified placement capacity required")
        if request.action == "assign_sessions":
            from backend.onprem.domain.intents.admission_contracts import AdmissionBlocked, PendingAdmission
            from backend.onprem.domain.intents.admission_contracts import SessionAssignment
            try:
                if set(request.parameters) - {"mode", "pending_admissions"}:
                    raise AdmissionBlocked("Unknown assignment parameters")
                assignment = SessionAssignment(request.target_id, request.parameters.get("mode", "new_sessions"),
                    tuple(PendingAdmission.from_dict(v) for v in request.parameters.get("pending_admissions", ())),
                    request.session_keys)
                assignment.validate_authority(owner_id=request.owner_id,
                    native_target_upf_id=before.get("native_upf_id"), now=time.time(),
                    migration_supported=self.api.capabilities().get("session_migration") is True)
            except (AdmissionBlocked, ValueError, TypeError, KeyError) as exc:
                raise ActuationBlocked(str(exc)) from None
            if not all(before.get(k) is True for k in ("ready", "pfcp_associated", "path_verified", "smf_selected")):
                raise ActuationBlocked("UPF data path must be ready before session assignment")
        return {"action": request.action, "version": before["version"]}

    def mutate(self, request, before):
        self.preflight(request, before)
        kw = {"owner_id": request.owner_id, "operation_id": request.operation_id,
              "expected_version": before["version"]}
        if request.action in {"add_upf", "place_nf"}:
            placement = {k: request.parameters[k] for k in ('template_id', 'node_id', 'facility_id')
                         if k in request.parameters}
            self.api.deploy(request.target_id, **placement, **kw)
            actual = self.inspect(request)
            if 'facility_id' in request.parameters:
                from backend.onprem.runtime.scenarios.engine import remaining_timeout
                deadline = time.monotonic() + remaining_timeout(60)
                while not all(actual.get(k) is True for k in ("ready", "pfcp_associated", "path_verified")):
                    if actual.get('recovery_required') or actual.get('owner_id') not in (None, request.owner_id):
                        raise ActuationBlocked('UPF deployment needs recovery or ownership changed')
                    remaining = min(deadline - time.monotonic(), remaining_timeout(60))
                    if remaining <= 0:
                        raise ActuationBlocked('UPF readiness deadline expired')
                    time.sleep(min(.25, remaining))
                    actual = self.inspect(request)
            if not all(actual.get(k) is True for k in ("ready", "pfcp_associated", "path_verified")):
                return {"phase": "waiting_for_path"}
            if 'facility_id' in request.parameters:
                proof = self.activation_preflight(request, actual)
                if proof is None:
                    if self.confirmed(request, actual):
                        return {"phase": "native_request_complete"}
                    raise ActuationBlocked("UPF placement identity changed before SMF selection")
                self.activate_deployed(request, proof)
                return {"phase": "native_request_complete"}
            kw["expected_version"] = actual["version"]
            self.api.configure_smf(request.target_id, accepting=True, **kw)
        elif request.action == "assign_sessions":
            self.api.assign(request.target_id, request.session_keys,
                mode=request.parameters.get("mode", "new_sessions"),
                pending_admissions=request.parameters.get("pending_admissions", ()), **kw)
        elif request.action == "drain_and_remove":
            self.api.configure_smf(request.target_id, accepting=False, **kw)
            actual = self.inspect(request)
            if actual.get("active_session_keys") != [] or actual.get("accepting") is not False:
                return {"phase": "draining"}
            kw["expected_version"] = actual["version"]
            self.api.remove(request.target_id, **kw)
        return {"phase": "native_request_complete"}

    def observe(self, request, mutation):
        return self.inspect(request)

    def activation_preflight(self, request, observed):
        """Read-only continuation proof after a previously dispatched deployment."""
        if request.action not in {'add_upf', 'place_nf'}:
            return None
        if (observed.get('owner_id') != request.owner_id
                or observed.get('operation_id') != request.operation_id
                or observed.get('node_id') != request.parameters.get('node_id')
                or observed.get('template_id') != request.parameters.get('template_id')
                or ('facility_id' in request.parameters and
                    observed.get('facility_id') != request.parameters['facility_id'])
                or not observed.get('pod_uid') or observed.get('exists') is not True):
            return None
        if (not all(observed.get(k) is True for k in ('ready', 'pfcp_associated', 'path_verified'))
                or observed.get('smf_selected') is True):
            return None
        return {'expected_version': observed['version'], 'pod_uid': observed['pod_uid']}

    def deploy_for_placement(self, request, before):
        """Placement journals deployment and later SMF selection separately."""
        self.preflight(request, before)
        placement = {k: request.parameters[k] for k in ('template_id', 'node_id', 'facility_id')
                     if k in request.parameters}
        return self.api.deploy(request.target_id, **placement, owner_id=request.owner_id,
            operation_id=request.operation_id, expected_version=before['version'])

    def activate_deployed(self, request, proof):
        """Executor-only continuation; never deploy or replace an existing UPF."""
        actual = self.inspect(request)
        if self.activation_preflight(request, actual) != proof:
            raise ActuationBlocked('UPF activation proof changed before SMF selection')
        return self.api.configure_smf(request.target_id, accepting=True, owner_id=request.owner_id,
            operation_id=request.operation_id, expected_version=proof['expected_version'])

    def confirmed(self, request, observed):
        if observed.get("owner_id") != request.owner_id or observed.get("operation_id") != request.operation_id:
            return False
        if request.action == "drain_and_remove":
            return observed.get("exists") is False and observed.get("active_session_keys") == []
        if request.action == "assign_sessions":
            if request.parameters.get("mode", "new_sessions") == "new_sessions":
                expected = {p["identity"]["nonce"] for p in request.parameters.get("pending_admissions", ())}
                handles = observed.get("admission_handles", ())
                return bool(expected) and observed.get("admissions_installed") is True and {
                    h.get("admission", {}).get("identity", {}).get("nonce") for h in handles
                    if h.get("admission", {}).get("owner_id") == request.owner_id
                    and h.get("operation_id") == request.operation_id} == expected
            return (bool(request.session_keys)
                    and set(request.session_keys) <= set(observed.get("active_session_keys", ()))
                    and all(observed.get("receiver_bytes_by_session", {}).get(k, 0) > 0 for k in request.session_keys))
        return (('facility_id' not in request.parameters or
                 observed.get('facility_id') == request.parameters['facility_id'] == observed.get('commissioned_facility_id'))
                and all(observed.get(k) is True for k in ("ready", "pfcp_associated", "path_verified", "smf_selected"))
                and observed.get("node_id") == request.parameters.get("node_id")
                and observed.get("template_id") == request.parameters.get("template_id"))

    def restore(self, request, before, installed):
        now = self.inspect(request)
        if now.get("owner_id") != request.owner_id or now.get("operation_id") != request.operation_id:
            raise ActuationBlocked("UPF operation owner changed")
        result = self.api.restore(request.target_id, before, owner_id=request.owner_id,
                         operation_id=request.operation_id, expected_version=now["version"])
        if result.get("pending") is True:
            return {"restored": False, "pending": True, "source": "native-upf-controller"}
        actual = self.inspect(request)
        fields = ("exists", "owner_id", "operation_id", "active_session_keys", "accepting", "node_id")
        if before.get('ownership_scope')=='pending-admissions':
            fields=('exists','owner_id','operation_id','node_id','pod_uid','native_upf_id')
        return {"restored": all(actual.get(k) == before.get(k) for k in fields),
                "source": "native-upf-controller"}

    def prepare_drain(self,request,before,installed):
        actual=self.inspect(request)
        if actual.get('owner_id')!=request.owner_id or actual.get('operation_id')!=request.operation_id:
            raise ActuationBlocked('UPF drain owner changed')
        if actual.get('admissions_closed') is True and actual.get('selection_closed') is True:
            return dict(admissions_closed=True,selection_closed=True,native_ues_gone=False,
                source='native-upf-controller')
        self.api.prepare_drain(request.target_id,owner_id=request.owner_id,
            operation_id=request.operation_id,expected_version=actual['version'])
        observed=self.inspect(request)
        closed=(observed.get('owner_id')==request.owner_id and observed.get('operation_id')==request.operation_id
            and observed.get('admissions_closed') is True and observed.get('selection_closed') is True)
        return dict(admissions_closed=closed,selection_closed=closed,native_ues_gone=False,
            source='native-upf-controller')

    def restoration_state(self, request, before, installed):
        actual = self.inspect(request)
        if (actual.get("restoration_owner_id") != request.owner_id
                or actual.get("restoration_operation_id") != request.operation_id):
            return {"restored": False, "pending": False, "source": "native-upf-controller"}
        fields = ("exists", "owner_id", "operation_id", "active_session_keys", "accepting", "node_id")
        if before.get('ownership_scope')=='pending-admissions':
            fields=('exists','owner_id','operation_id','node_id','pod_uid','native_upf_id')
        if before.get('exists') is True:
            restored=(actual.get('existing_baseline_restored')==_version(before)
                and all(actual.get(k)==before.get(k) for k in fields) and not actual.get('admission_handles'))
            return dict(restored=restored,pending=False,source='native-upf-controller')
        restored = (actual.get("restored") is True and actual.get("cleanup_pending") is False
                    and all(actual.get(k) == before.get(k) for k in fields))
        return {"restored": restored, "pending": not restored and (
            actual.get("restoration_pending") is True or actual.get("cleanup_pending") is True),
            "source": "native-upf-controller"}

    def resolve_effect_session_keys(self, receipt):
        """Only newly created, native-confirmed bindings may become effect targets."""
        request = receipt.request
        if request.action != "assign_sessions" or request.parameters.get("mode", "new_sessions") != "new_sessions":
            return request.session_keys
        observed = self.inspect(request)
        if not self.confirmed(request, observed) or observed.get("bindings_complete") is not True:
            return None
        keys = observed.get("bound_session_keys", ())
        expected = len(request.parameters.get("pending_admissions", ()))
        if not keys or len(keys) != expected or len(set(keys)) != expected:
            return None
        return tuple(keys)


class NodeProvisioner:
    """Provider-backed node acquisition; VM creation alone is never a capacity receipt."""
    def __init__(self, provider, *, pools):
        self.provider, self.pools = provider, frozenset(pools)

    def capabilities(self):
        configured = self.provider.capabilities().get("provision_node") is True and bool(self.pools)
        return (Capability("provision_node", "configured" if configured else "not_configured"),)

    def inspect(self, request):
        value = self.provider.inspect(request.target_id)
        if (not value.get("version") or value.get("source") != "native-node-provider"
                or value.get("target_id") != request.target_id):
            raise ActuationBlocked("Native node state unavailable")
        return value

    def preflight(self, request, before):
        if request.parameters.get("pool_id") not in self.pools:
            raise ActuationBlocked("Node pool is not commissioned")
        if before.get("exists") is True:
            raise ActuationBlocked("Node acquisition requires a new provider resource identity")
        if before.get("owner_id") not in (None, request.owner_id):
            raise ActuationBlocked("Node has a foreign owner")
        if before.get("physical_capacity_available") is not True or before.get("budget_available") is not True:
            raise ActuationBlocked("Provider capacity or budget is exhausted")
        return {"capacity_checked": True, "budget_checked": True}

    def mutate(self, request, before):
        self.preflight(request, before)
        return self.provider.acquire(request.target_id, pool_id=request.parameters["pool_id"],
            owner_id=request.owner_id, operation_id=request.operation_id, expected_version=before["version"])

    def observe(self, request, mutation):
        return self.inspect(request)

    def confirmed(self, request, observed):
        return (observed.get("owner_id") == request.owner_id and observed.get("operation_id") == request.operation_id
                and all(observed.get(k) is True for k in ("exists", "ready", "network_verified", "allocatable_verified"))
                and observed.get("additional_physical_capacity") is True)

    def restore(self, request, before, installed):
        now = self.inspect(request)
        if now.get("owner_id") != request.owner_id or now.get("operation_id") != request.operation_id:
            raise ActuationBlocked("Node operation owner changed")
        if now.get("workload_count") != 0 or now.get("active_session_keys") != []:
            raise ActuationBlocked("Node must be drained before release")
        self.provider.release(request.target_id, owner_id=request.owner_id,
            operation_id=request.operation_id, expected_version=now["version"])
        actual = self.inspect(request)
        return {"restored": actual.get("exists") == before.get("exists"), "source": "native-node-provider"}

