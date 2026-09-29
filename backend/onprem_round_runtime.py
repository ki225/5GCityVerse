"""Serial native scenario execution. No synthetic observations or policy fallback.

The UE controller must already be running under its process fence. This worker
owns application admission, not a second native reconciliation loop. Policy
strategies remain disabled until a separately verified actuator is attached.
"""
from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import math
import logging
import time
from uuid import uuid4

from backend.onprem_rounds import RoundConflict, bind_scenarios, slice_counts, validate_round
from backend.onprem_ue import ENDPOINTS, SLICES, EvidenceUnavailable, seconds, timestamp
from backend.onprem_kubeadm import TRAFFIC_IMAGE
from backend.onprem_policy import PolicyBlocked
from backend.onprem_calibration import CalibrationAdmission, CalibrationBlocked, PROFILE_ID


class RoundRuntimeBlocked(RuntimeError):
    pass


class ReleaseProofBlocked(RoundRuntimeBlocked):
    """Only locally assigned fixed codes, never remote exception text."""
    def __init__(self, code, proof_age=None):
        super().__init__("Native release proof blocked: " + code)
        self.code, self.proof_age = code, proof_age


def native_receiver_pods(pods, namespace):
    """Resolve the actual renderer's N6 identity; never infer from Pod prefixes."""
    result = {}
    uids = set()
    for name in SLICES:
        matches = [pod for pod in pods if pod.get("metadata", {}).get("labels", {}).get("app.kubernetes.io/name") == "n6-" + name]
        if len(matches) != 1:
            raise RoundRuntimeBlocked("Every slice requires exactly one native N6 receiver")
        pod = matches[0]
        meta, labels = pod["metadata"], pod["metadata"].get("labels", {})
        uid = meta.get("uid")
        if (labels.get("cityverse.io/runtime") != "kubeadm" or labels.get("cityverse.io/role") != "upf"
                or meta.get("namespace") != namespace or not isinstance(uid, str) or not uid or uid in uids
                or not isinstance(meta.get("name"), str) or not meta["name"].startswith("n6-" + name + "-")
                or meta.get("deletionTimestamp") or pod.get("status", {}).get("phase") != "Running"
                or not any(c.get("name") == "traffic" and c.get("image") == TRAFFIC_IMAGE
                           for c in pod.get("spec", {}).get("containers", []))):
            raise RoundRuntimeBlocked("Native N6 receiver ownership, UID or pinned traffic image is unverified")
        result[name] = pod
        uids.add(uid)
    return result


def fresh(value, now=None):
    try:
        return -1 <= (time.time() if now is None else now) - seconds(value) <= 15
    except (TypeError, ValueError):
        return False


def action(kind, **details):
    return {"id": str(uuid4()), "kind": kind, "requested": True,
            "accepted": False, "installed": False, "effectVerified": False,
            "requestedAt": timestamp(), **details}


def failure_code(exc):
    # Fixed local validation strings only. Never publish arbitrary remote
    # exceptions, stderr, commands, callback URLs or credentials.
    if isinstance(exc, RoundRuntimeBlocked) and str(exc) == 'ue.registration_rejected':
        return 'ue.registration_rejected'
    batch_codes = {
        "Invalid batch native UPF epoch": "batch.native_upf_epoch_invalid",
        "Aggregate offered load must be bounded integer kbps": "batch.aggregate_budget_invalid",
        "Per-UE offered load must fit the explicit aggregate budget": "batch.per_ue_budget_invalid",
        "Incomplete or malformed batch binding": "batch.binding_malformed",
        "Native DNN/S-NSSAI/UPF identity mismatch": "batch.native_identity_mismatch",
        "Fresh complete native binding required": "batch.native_binding_unavailable",
        "Fresh native batch snapshot required": "batch.native_snapshot_unavailable",
        "Exact batch token/job intent must be durably reserved before execution": "batch.intent_not_reserved",
        "Receiver worker failed before readiness": "batch.receiver_readiness_failed",
        "Batch receiver readiness deadline exceeded": "batch.receiver_readiness_timeout",
        "Malformed, foreign or duplicate worker output": "batch.worker_output_invalid",
        "Invalid actual worker record": "batch.worker_record_invalid",
        "Incomplete worker result set": "batch.worker_result_incomplete",
        "Native binding changed during actual batch traffic": "batch.native_binding_changed",
        "Batch cleanup remains unverified": "batch.cleanup_unverified",
        "Batch windows did not overlap or remain jointly fresh": "batch.windows_not_jointly_fresh",
        "Incomplete, future or stale batch window": "batch.window_stale_or_incomplete",
    }
    source_codes = {
        "batch.receiver_socket_identity_mismatch", "batch.client_socket_identity_mismatch",
        "batch.iperf_cookie_mismatch", "batch.worker_failed", "batch.worker_result_invalid",
        "batch.worker_timestamp_invalid", "batch.receiver_timestamp_invalid",
        "batch.native_binding_changed", "batch.cleanup_unverified", "batch.window_unverified",
        "batch.offered_load_mismatch", "batch.receiver_readiness_failed", "batch.failure_persistence_failed",
        "batch.native_snapshot_unavailable",
    }
    if isinstance(exc, RoundRuntimeBlocked):
        source_code = getattr(exc, "code", None)
        if isinstance(source_code, str) and source_code in source_codes | set(batch_codes.values()):
            return source_code
    if isinstance(exc, PolicyBlocked):
        # A source may attach a structured code, but its content is still
        # untrusted until explicitly allowlisted here.
        source_code = getattr(exc, "code", None)
        if isinstance(source_code, str) and source_code in source_codes | set(batch_codes.values()):
            return source_code
        return batch_codes.get(str(exc), "policy.blocked")
    return "runtime.guard_rejected" if isinstance(exc, RoundRuntimeBlocked) else "runtime.unexpected_failure"


def safe_reason(exc):
    if isinstance(exc, PolicyBlocked):
        code = failure_code(exc)
        return "PolicyBlocked" + (" [" + code + "]" if code != "policy.blocked" else "")
    return str(exc) if isinstance(exc, RoundRuntimeBlocked) else type(exc).__name__


def validate_window(job, report, *, now=None):
    """Validate the production traffic receipt, including its exact owner/window."""
    now = time.time() if now is None else now
    if (not isinstance(report, dict) or report.get("source") != "native-iperf3-receiver"
            or report.get("binding") != job["binding"]
            or any(report.get(field) != job[key] for field, key in (
                ("direction", "direction"), ("receiverPodUid", "receiver_uid"),
                ("endpoint", "endpoint"), ("port", "port"),
                ("durationSeconds", "duration"), ("offeredTargetMbps", "offered_mbps")))):
        raise RoundRuntimeBlocked("Receiver window identity or request does not match")
    fields = ("startedAt", "finishedAt", "receivedMbps", "offeredObservedMbps",
              "receivedBytes", "packets", "lostPackets")
    if any(type(report.get(k)) not in (int, float) or not math.isfinite(report[k])
           or report[k] < 0 for k in fields):
        raise RoundRuntimeBlocked("Receiver window requires finite nonnegative measurements")
    elapsed = report["finishedAt"] - report["startedAt"]
    if (not -1 <= now - report["finishedAt"] <= 15
            or not job["duration"] - 2 <= elapsed <= job["duration"] + 30
            or report["packets"] <= 0 or report["lostPackets"] > report["packets"]
            or report["offeredObservedMbps"] <= 0):
        raise RoundRuntimeBlocked("Receiver window is stale, future-dated or incomplete")


class NativeRoundResources:
    """Production bridge to native collector, exact Pod UIDs and iperf sidecars.

    policy_quiet must check the durable AF journal for unknown/live ownership.
    It is mandatory even for NONE: an earlier uncertain external policy may not
    be hidden by selecting a strategy that creates no additional AF policy.
    """
    def __init__(self, controller, traffic, *, policy_quiet, duration=5,
                 offered_mbps=None, concurrency=4):
        if controller.driver is None or not callable(policy_quiet):
            raise ValueError("Native mutation driver and durable policy guard required")
        if type(duration) is not int or not 5 <= duration <= 30:
            raise ValueError("Measurement duration must be 5–30 seconds")
        if type(concurrency) is not int or not 1 <= concurrency <= 8:
            raise ValueError("Traffic concurrency must be 1–8")
        self.controller, self.traffic, self.policy_quiet = controller, traffic, policy_quiet
        self.batch = None  # Separate opt-in provider; legacy sequential default.
        self.duration, self.concurrency = duration, concurrency
        self.offered = offered_mbps or {"baseline": 1, "concert": 4, "typhoon": 2,
                                       "accident": 2, "medical": 2, "iot_surge": 1}
        if set(self.offered) != {"baseline", "concert", "typhoon", "accident", "medical", "iot_surge"} or any(
                type(n) is not int or not 1 <= n <= 20 for n in self.offered.values()):
            raise ValueError("A bounded offered-load profile is required for every group")

    def _pods(self):
        return self.controller.driver.kubectl("get", "pods", "-o", "json")["items"]

    def _traffic_absent(self, pods):
        # Observed process absence, not merely a completed kubectl connection.
        check = "for p in /proc/[0-9]*/comm; do [ -r \"$p\" ] || continue; read -r n < \"$p\"; [ \"$n\" != iperf3 ] || exit 1; done; printf absent"
        receivers = native_receiver_pods(pods, self.controller.driver.namespace)
        managed = [pod for pod in pods if pod["metadata"].get("labels", {}).get("cityverse.io/managed-by") == "onprem-ue-controller"]
        def check_one(pod):
            name, uid = pod["metadata"]["name"], pod["metadata"].get("uid")
            if not uid or not any(c.get("name") == "traffic" and c.get("image") == TRAFFIC_IMAGE for c in pod["spec"]["containers"]):
                raise RoundRuntimeBlocked("Traffic process owner or pinned sidecar is unavailable")
            self.traffic.pod(name, uid)
            raw = self.traffic._run(["exec", name, "-c", "traffic", "--", "sh", "-c", check])
            self.traffic.pod(name, uid)
            if raw.strip() != "absent":
                return False
            return True
        # Independent fixed-scope reads; each keeps both exact-UID fences.
        # Waiting for all futures also prevents an early false result from
        # leaving unobserved background commands after cleanup returns.
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(check_one, [*receivers.values(), *managed]))
        return all(results)

    def _ran_context_proof(self):
        observe = getattr(self.controller.driver, "observe_gnb_contexts", None)
        if not callable(observe):
            raise ReleaseProofBlocked("release.ran_context_unavailable")
        try:
            proof = observe()
        except EvidenceUnavailable:
            raise ReleaseProofBlocked("release.ran_context_unavailable") from None
        if (not isinstance(proof, dict) or proof.get("source") != "native-gnb-nr-cli-ue-count"
                or proof.get("scope") != "four-kubeadm-gnb-pods"
                or not isinstance(proof.get("readouts"), dict)
                or set(proof.get("readouts", {})) != set(SLICES)):
            raise ReleaseProofBlocked("release.ran_context_unavailable")
        readouts, observed = proof["readouts"], []
        counts = {}
        for name in SLICES:
            row = readouts.get(name, {})
            count = row.get("ueCount")
            if type(count) is not int or count < 0 or not fresh(row.get("observedAt")):
                raise ReleaseProofBlocked("release.ran_context_unavailable")
            counts[name] = count
            observed.append(seconds(row["observedAt"]))
        if any(counts.values()):
            raise ReleaseProofBlocked("release.ran_contexts_remain")
        return {"metadata": {"source": proof["source"], "scope": proof["scope"],
                             "observedAt": timestamp(min(observed)),
                             "counts": counts, "readouts": deepcopy(readouts)},
                "observed": observed}

    async def release_proof(self, snapshot=None):
        return await asyncio.to_thread(self._release_proof, snapshot)

    def _release_proof(self, snapshot):
        current = self.controller.store.current()
        generation = current["generation"] if current else 0
        if current and any(current["desired"].values()):
            raise RoundRuntimeBlocked("Native generation still requests UEs")
        evidence = self.controller.adapter.observe_release(generation)
        if evidence.get("generation") != generation or not fresh(evidence.get("observedAt")):
            raise ReleaseProofBlocked("release.snapshot_invalid")
        observed = [seconds(evidence['observedAt'])]
        for key in ("ue", "amf", "smf", "upf"):
            source = evidence.get("sources", {}).get(key, {})
            if source.get("available") is not True or not fresh(source.get("observedAt")):
                raise ReleaseProofBlocked("release.source_" + key + "_unavailable")
            observed.append(seconds(source['observedAt']))
        # Native collector retains unresolved known SMF refs and unattributed
        # kernel sessions as rows; even an unregistered row blocks admission.
        if evidence.get("ues") != []:
            raise ReleaseProofBlocked("release.known_resources_remain")
        ran = self._ran_context_proof()
        observed.extend(ran["observed"])
        observed.append(time.time())
        pods = self._pods()
        owned = [p for p in pods if p["metadata"].get("labels", {}).get("cityverse.io/managed-by") == "onprem-ue-controller"]
        quiet = self.policy_quiet() is True
        observed.append(time.time())
        traffic_absent = self._traffic_absent(pods)
        latest = self.controller.store.current()
        if (latest['generation'] if latest else 0) != generation or (latest and any(latest['desired'].values())):
            raise ReleaseProofBlocked("release.generation_changed")
        oldest = min(observed)
        proof_age = time.time() - oldest
        if not -1 <= proof_age <= 15:
            raise ReleaseProofBlocked("release.proof_expired", round(proof_age, 3))
        return {"trafficStopped": traffic_absent, "policiesAbsent": quiet,
                "rulesRestored": quiet and not evidence["ues"], "uesReleased": True,
                "podsAbsent": not owned, "observedAt": timestamp(oldest),
                "proofAgeSeconds": round(proof_age, 3),
                "scope": "known-round-and-managed-runtime",
                "ranContextProof": ran["metadata"],
                "globalSmfInventoryComplete": evidence["sources"]["smf"].get("inventoryComplete") is True}

    async def baseline(self):
        proof = await self.release_proof()
        return all(proof.get(k) is True for k in ("trafficStopped", "policiesAbsent", "rulesRestored", "uesReleased", "podsAbsent"))

    async def prepare_cleanup(self, snapshot):
        # Restart may leave timeout-owned iperf processes running even though
        # the Python future no longer exists. Observe their exit before NAS
        # deregistration; do not kill unrelated processes or assume exit.
        if any(a.get("kind") == "traffic_window" and a.get("mode") == "batch" for a in snapshot.get("actions", [])):
            if self.batch is None:
                raise RoundRuntimeBlocked("Durable batch work requires exact-token recovery")
            await self.batch.cleanup(snapshot)
        def observe():
            return self.policy_quiet() is True and self._traffic_absent(self._pods())
        return await asyncio.to_thread(observe)

    async def request(self, counts):
        return await self.controller.request(counts)

    def status(self):
        return self.controller.status()

    def current_generation(self):
        return self.controller.store.current()

    def _guard(self, binding):
        status = self.status()
        if status.get("generation") != binding["generation"] or not fresh(status.get("observedAt")):
            return False
        rows = [r for r in status.get("perUe", []) if r.get("supi") == binding["supi"]]
        return len(rows) == 1 and rows[0].get("trafficVerified") is True and all(
            rows[0].get(k) == binding[v] for k, v in (("ip", "ip"), ("sessionId", "sessionId"),
                                                     ("podUid", "podUid"), ("interface", "tun"), ("upf", "upf")))

    async def traffic_jobs(self, snapshot):
        pods = await asyncio.to_thread(self._pods)
        receivers = native_receiver_pods(pods, self.controller.driver.namespace)
        result = []
        for index, binding in enumerate(snapshot["perUe"]):
            ue = [p for p in pods if p["metadata"].get("uid") == binding["podUid"]]
            if len(ue) != 1:
                raise RoundRuntimeBlocked("Unique UE and slice receiver Pod required")
            receiver = receivers[binding["slice"]]
            for direction in ("ul", "dl"):
                result.append({"binding": {**binding, "ip": binding["ueIp"], "generation": snapshot["generation"]},
                               "ue_pod": ue[0]["metadata"]["name"], "receiver_pod": receiver["metadata"]["name"],
                               "receiver_uid": receiver["metadata"]["uid"], "endpoint": ENDPOINTS[binding["slice"]],
                               "port": 20000 + index * 2 + int(direction == "dl"), "direction": direction,
                               "offered_mbps": self.offered[binding["scenario"]], "duration": self.duration})
        return result

    async def sample(self, job):
        return await asyncio.to_thread(self.traffic.sample, **job, guard=self._guard)


class NativeRoundCoordinator:
    """Durable NONE-policy worker; singleton admission is fenced by UEController.

    snapshot() never refreshes observation timestamps. start/cancel/recover are
    asynchronous and must run in the same application event loop.
    """
    capabilities = {"start": True, "staticPolicy": False, "aiPolicy": False,
                    "reason": "NONE uses real native traffic; official policy strategies remain capability-gated"}

    def __init__(self, ledger, resources, *, poll_seconds=2, setup_timeout=900,
                 cleanup_timeout=180, result_seconds=2, verified_max_ues=1,
                 monotonic=time.monotonic, calibration=None):
        if type(verified_max_ues) is not int or verified_max_ues != 1:
            raise ValueError("Verified traffic admission maximum remains 1 until independent acceptance")
        self.ledger, self.resources = ledger, resources
        self.verified_max_ues = verified_max_ues
        self.calibration = calibration if calibration is not None else CalibrationAdmission()
        if not isinstance(self.calibration, CalibrationAdmission):
            raise ValueError("Trusted operator calibration configuration required")
        self.capabilities = {**type(self).capabilities, **self.calibration.capabilities(),
                             "reason": ("Unverified commissioning: candidate load is not verified capacity; policies remain gated"
                                        if self.calibration.enabled else "NONE verified native profile remains at most 1 UE; policy strategies remain gated")}
        self.poll_seconds, self.setup_timeout = poll_seconds, setup_timeout
        self.cleanup_timeout, self.result_seconds = cleanup_timeout, result_seconds
        self._monotonic = monotonic
        self._lock = asyncio.Lock()
        self._task = None
        self._cancel = asyncio.Event()

    def _update(self, **patch):
        current = self.ledger.current()
        return self.ledger.update(current["roundId"], current["sequence"], patch)

    def _action(self, item):
        return self._update(actions=[*self.ledger.current()["actions"], item])

    def _finish_action(self, identifier, *, snapshot_patch=None, **patch):
        actions = deepcopy(self.ledger.current()["actions"])
        for item in actions:
            if item["id"] == identifier:
                item.update(patch)
        return self._update(actions=actions, **(snapshot_patch or {}))

    async def snapshot(self):
        snapshot = self.ledger.current()
        snapshot["capabilities"] = deepcopy(self.capabilities)
        from backend.onprem_rounds import maintenance_pending
        if maintenance_pending(snapshot):
            snapshot["capabilities"].update(start=False, staticPolicy=False, aiPolicy=False,
                                            reason="Maintenance reservation is unresolved")
        return snapshot

    def _maintenance_guard(self):
        from backend.onprem_rounds import maintenance_pending
        if maintenance_pending(self.ledger.current()):
            raise RoundConflict("Maintenance reservation is unresolved")

    async def start(self, body):
        body = validate_round(body)
        async with self._lock:
            self._maintenance_guard()
            current = self.ledger.current()
            # The ledger checks duplicate fingerprints before baseline gating.
            if current.get("requestId") == body["requestId"]:
                return self.ledger.reserve(body, baseline_verified=False, capabilities=self.capabilities)
            if current["roundId"] and current["stage"] != "completed":
                raise RoundConflict("Previous round still owns reserved resources")
            if body["strategy"] != "none":
                raise RoundConflict("Official policy strategy capability is not enabled")
            try:
                self.calibration.admit(total_ues=body["baselineUes"] + sum(body["events"].values()),
                                       strategy=body["strategy"], profile_id=PROFILE_ID)
            except CalibrationBlocked as exc:
                raise RoundConflict("Requested traffic concurrency exceeds the verified native profile or operator commissioning limit") from exc
            try:
                clean = await self.resources.baseline()
            except Exception as exc:
                # Exact trusted classes only: subclass names/messages may contain
                # remote data. Never log traceback, request body or exception text.
                error_type = {
                    TimeoutError: "TimeoutError", OSError: "OSError",
                    ValueError: "ValueError", RuntimeError: "RuntimeError",
                    EvidenceUnavailable: "EvidenceUnavailable",
                    RoundRuntimeBlocked: "RoundRuntimeBlocked",
                    ReleaseProofBlocked: "ReleaseProofBlocked",
                    PolicyBlocked: "PolicyBlocked",
                }.get(type(exc), "UnknownError")
                logging.getLogger(__name__).warning(
                    "Native admission blocked phase=resource_baseline errorType=%s", error_type)
                raise RoundConflict("Fresh known-scope resource baseline is unavailable") from None
            snapshot = self.ledger.reserve(body, baseline_verified=clean, capabilities=self.capabilities)
            if snapshot["stage"] == "completed" or snapshot["roundId"] != self.ledger.current()["roundId"]:
                return snapshot
            self._cancel.clear()
            self._task = asyncio.create_task(self._execute(snapshot["roundId"]))
            return snapshot

    async def cancel(self, round_id, request_id=None):
        async with self._lock:
            self._maintenance_guard()
            current = self.ledger.current()
            if current["roundId"] != round_id:
                raise RoundConflict("Cancellation does not own current round")
            if current["stage"] == "completed":
                return current
            self._cancel.set()
            if not self._task or self._task.done():
                self._task = asyncio.create_task(self._recover())
            return self.ledger.current()

    async def recover(self):
        """Invoke once after native controller acquires its process fence."""
        async with self._lock:
            self._maintenance_guard()
            current = self.ledger.current()
            if current["roundId"] and current["stage"] != "completed" and (not self._task or self._task.done()):
                self._task = asyncio.create_task(self._recover())

    async def wait(self):
        if self._task:
            await asyncio.shield(self._task)

    async def close(self):
        # Do not cancel asyncio.to_thread workers: the bounded native commands
        # must return before normal owned cleanup can be claimed.
        self._cancel.set()
        await self.wait()

    def _check_cancel(self):
        if self._cancel.is_set():
            raise RoundRuntimeBlocked("Round cancelled")

    async def _execute(self, round_id):
        try:
            snapshot = self.ledger.current()
            if snapshot["roundId"] != round_id:
                raise RoundRuntimeBlocked("Round ownership changed")
            self._check_cancel()
            if snapshot["allocation"]["total"]:
                self._update(stage="allocating")
                intent = action("ue_allocation", counts=slice_counts(snapshot["allocation"]))
                self._action(intent)  # Journal precedes the controller write.
                result = await self.resources.request(intent["counts"])
                self._finish_action(intent["id"], accepted=True, generation=result["generation"],
                                    snapshot_patch={"generation": result["generation"], "stage": "registering"})
                await self._established()
                await self._measure("measuring_baseline")
                self._action({**action("no_additional_policy"), "requested": False,
                              "reason": "Existing four slices and baseline core QoS are unchanged"})
                await self._measure("measuring_result")
            else:
                self._action({**action("zero_workload"), "requested": False,
                              "reason": "No UE, traffic worker or AI action started"})
            self._check_cancel()
            if snapshot["allocation"]["total"]:
                self._update(stage="results_ready", executionOutcome="passed")
                await asyncio.sleep(self.result_seconds)
            else:
                # There is no measurement result or UE generation for zero work.
                self._update(executionOutcome="passed")
        except Exception as exc:
            self._record_execution_failure(exc)
        finally:
            await self._cleanup()

    def _record_execution_failure(self, exc):
        """Persist sanitized causal stage atomically before cleanup changes it."""
        current = self.ledger.current()
        if any(item.get("kind") == "execution_failure" for item in current["actions"]):
            return  # Retry/recovery must not replace the original cause.
        stage = current.get("stage")
        stages = {"preflight", "allocating", "registering", "establishing_pdu",
                  "verifying_connectivity", "measuring_baseline", "measuring_result", "results_ready"}
        receipt = {**action("execution_failure"), "requested": False,
                   "stage": stage if stage in stages else "unknown",
                   "code": failure_code(exc), "observedAt": timestamp(),
                   "errorType": "PolicyBlocked" if isinstance(exc, PolicyBlocked) else
                       "RoundRuntimeBlocked" if isinstance(exc, RoundRuntimeBlocked) else "UnexpectedError"}
        if isinstance(getattr(exc, "nativeSnapshotDiagnostic", None), dict):
            receipt["nativeSnapshotDiagnostic"] = deepcopy(exc.nativeSnapshotDiagnostic)
        self._update(executionOutcome="cancelled" if self._cancel.is_set() else "failed",
                     actions=[*current["actions"], receipt],
                     errors=[*current["errors"], "Execution blocked: " + safe_reason(exc)])

    async def _established(self):
        deadline = self._monotonic() + self.setup_timeout
        ranks = {"registering": 0, "establishing_pdu": 1, "verifying_connectivity": 2}
        while self._monotonic() < deadline:
            self._check_cancel()
            snapshot, status = self.ledger.current(), self.resources.status()
            if status.get("generation") != snapshot["generation"]:
                raise RoundRuntimeBlocked("Native generation was superseded")
            if fresh(status.get("observedAt")):
                stage = {"registering": "registering", "establishing_pdu": "establishing_pdu"}.get(status.get("status"), "verifying_connectivity")
                stage = max((snapshot["stage"], stage), key=lambda s: ranks[s])
                counts = {k: status.get(k) for k in ("allocated", "registered", "pduEstablished", "trafficVerified")}
                self._update(stage=stage, counts=counts, observedAt=status["observedAt"])
                rejected = [row for row in status.get('perUe', [])
                            if row.get('failureCode') == 'ue.registration_rejected'
                            and row.get('generation') == snapshot['generation']
                            and row.get('nas', {}).get('podUid') == row.get('podUid')
                            and row.get('nas', {}).get('supi') == row.get('supi')
                            and row.get('nas', {}).get('generation') == snapshot['generation']
                            and row.get('nas', {}).get('source') == 'owned-ueransim-nr-cli-status'
                            and row.get('nas', {}).get('rmState') == 'RM-DEREGISTERED'
                            and row.get('nas', {}).get('updateState') == '5U3-ROAMING-NOT-ALLOWED'
                            and str(row.get('nas', {}).get('mmState', '')).startswith('MM-DEREGISTERED/')
                            and fresh(row.get('nas', {}).get('observedAt'))]
                if rejected:
                    self._update(perUe=deepcopy(rejected))
                    raise RoundRuntimeBlocked('ue.registration_rejected')
                if status.get("status") == "established":
                    if (not fresh(status.get("observedAt")) or not status.get("stableSince")
                            or seconds(status["observedAt"]) - seconds(status["stableSince"]) < 60
                            or any(v != snapshot["allocation"]["total"] for v in counts.values())):
                        raise RoundRuntimeBlocked("Native 60-second identity gate is incomplete")
                    bindings = bind_scenarios(snapshot["allocation"], status["perUe"])
                    if any(row.get("trafficVerified") is not True or not all(row.get(k) for k in ("podUid", "ip", "sessionId", "interface", "upf")) for row in bindings):
                        raise RoundRuntimeBlocked("Native UE binding is incomplete")
                    identities = [{k: row[k] for k in ("scenario", "supi", "slice", "podUid", "sessionId", "upf")}
                                  | {"ueIp": row["ip"], "tun": row["interface"]}
                                  | {k: row[k] for k in ("smContextRef", "pfcpSeid", "dnn", "sst", "sd", "upfEpoch")
                                     if row.get(k) is not None} for row in bindings]
                    self._update(perUe=identities, connectivityEvidence={
                        "source": "native-ue-controller", "roundId": snapshot["roundId"],
                        "generation": status["generation"], "stableSince": status["stableSince"],
                        "observedAt": status["observedAt"], "verifiedAt": timestamp(),
                        "identities": deepcopy(identities),
                        "evidenceSources": deepcopy(status.get("evidenceSources", []))})
                    return
            await asyncio.sleep(self.poll_seconds)
        raise RoundRuntimeBlocked("Native connectivity setup deadline exceeded")

    async def _measure(self, stage):
        self._check_cancel()
        snapshot = self._update(stage=stage, measurements=[])
        if getattr(self.resources, "batch", None) is not None and self.resources.batch.enabled:
            await self._measure_batch(stage, snapshot)
            return
        jobs = await self.resources.traffic_jobs(snapshot)
        if len(jobs) != snapshot["allocation"]["total"] * 2:
            raise RoundRuntimeBlocked("Each UE requires independent UL and DL receiver windows")
        expected = {(row["supi"], direction) for row in snapshot["perUe"] for direction in ("ul", "dl")}
        actual = [(job["binding"]["supi"], job["direction"]) for job in jobs]
        owners = {row["supi"]: row for row in snapshot["perUe"]}
        if (len(expected) != len(jobs) or len(set(actual)) != len(actual) or set(actual) != expected
                or any(job["binding"] != {**owners[job["binding"]["supi"]],
                                         "ip": owners[job["binding"]["supi"]]["ueIp"],
                                         "generation": snapshot["generation"]} for job in jobs)):
            raise RoundRuntimeBlocked("Traffic jobs must cover each exact owned UE once per direction")
        journal = action("traffic_window", stage=stage, jobs=jobs)
        self._action(journal)  # Exact identities/ports are durable before exec.
        semaphore = asyncio.Semaphore(self.resources.concurrency)
        rows = {}
        async def sample(job):
            async with semaphore:
                self._check_cancel()
                report = await self.resources.sample(job)
                self._check_cancel()
                validate_window(job, report)
                binding = job["binding"]
                row = rows.setdefault(binding["supi"], {k: binding[k] for k in ("supi", "scenario", "sessionId", "podUid", "ueIp", "tun", "upf")}
                                      | {"roundId": snapshot["roundId"], "generation": snapshot["generation"],
                                         "policyRevision": snapshot["policyRevision"], "source": "receiver",
                                         "observedAt": None, "receivedUplinkMbps": None, "receivedDownlinkMbps": None,
                                         "rttMs": None, "windows": []})
                row["receivedUplinkMbps" if job["direction"] == "ul" else "receivedDownlinkMbps"] = report["receivedMbps"]
                row["windows"].append(report)
                # Oldest constituent window controls freshness; never re-date UL
                # merely because the later reverse-DL command has completed.
                row["observedAt"] = timestamp(min(w["finishedAt"] for w in row["windows"]))
                self._update(measurements=list(rows.values()),
                             observedAt=timestamp(min(w["finishedAt"] for row in rows.values() for w in row["windows"])))
                return report
        results = await asyncio.gather(*(sample(job) for job in jobs), return_exceptions=True)
        # gather drains every bounded process before cleanup, even after cancel.
        if any(isinstance(r, BaseException) for r in results):
            raise RoundRuntimeBlocked("One or more actual receiver windows failed")
        # A later DL/queued UE can outlive an earlier UL's freshness budget.
        now = time.time()
        for job, report in zip(jobs, results):
            validate_window(job, report, now=now)
        self._finish_action(journal["id"], accepted=True, installed=True, effectVerified=True,
                            finishedAt=timestamp(), reports=results)

    async def _measure_batch(self, stage, snapshot):
        journal = None
        def reserve(token, bindings, jobs, rates, budget, *, workload=None):
            nonlocal journal
            if journal is not None:
                raise RoundRuntimeBlocked("Batch intent cannot be replaced")
            self._check_cancel()
            journal = action("traffic_window", stage=stage, mode="batch", token=token,
                             bindings=bindings, jobs=jobs, offeredBySupi=rates,
                             aggregateKbps=budget, cleanupVerified=False)
            if workload is not None:
                journal["workload"] = deepcopy(workload)
            self._action(journal)
            return True
        try:
            result = await self.resources.batch.sample(snapshot, reserve, cancelled=self._cancel.is_set)
        except Exception:
            self._check_cancel()
            raise
        self._check_cancel()  # Cooperative drain: never cancel an in-flight exec.
        if (journal is None or result.get("token") != journal["token"]
                or result.get("workload") != journal.get("workload")
                or result.get("jobs") != journal["jobs"] or result.get("cleanupVerified") is not True):
            raise RoundRuntimeBlocked("Batch receipt lacks exact durable ownership and cleanup")
        reports = result.get("reports", [])
        owners = {row["supi"]: row for row in snapshot["perUe"]}
        expected = {(supi, direction) for supi in owners for direction in ("ul", "dl")}
        jobs = journal["jobs"]
        if (len(jobs) != len(expected) or len(reports) != len(jobs)
                or {(j["supi"], j["direction"]) for j in jobs} != expected):
            raise RoundRuntimeBlocked("Batch must measure every owned UE in both directions")
        rows, now = {}, time.time()
        for job, report in zip(jobs, reports):
            owner = owners[job["supi"]]
            binding = {**owner, "ip": owner["ueIp"], "generation": snapshot["generation"]}
            if (job["generation"] != snapshot["generation"] or job["ue_ip"] != owner["ueIp"]
                    or job["session_id"] != owner["sessionId"] or job["ue_uid"] != owner["podUid"]
                    or job["tun"] != owner["tun"] or job["upf_name"] != owner["upf"]
                    or any(job.get(k) != owner.get(v) for k, v in (("sm_context_ref", "smContextRef"),
                        ("pfcp_seid", "pfcpSeid"), ("upf_epoch", "upfEpoch"), ("dnn", "dnn"), ("sst", "sst"), ("sd", "sd")))):
                raise RoundRuntimeBlocked("Batch receipt belongs to another native PDU")
            validate_window({"binding": binding, "direction": job["direction"],
                             "receiver_uid": job["receiver_uid"], "endpoint": job["endpoint"],
                             "port": job["port"], "duration": job["duration"],
                             "offered_mbps": job["offered_kbps"] / 1000}, report, now=now)
            row = rows.setdefault(job["supi"], {k: owner[k] for k in ("supi", "scenario", "sessionId", "podUid", "ueIp", "tun", "upf")}
                                  | {"roundId": snapshot["roundId"], "generation": snapshot["generation"],
                                     "policyRevision": snapshot["policyRevision"], "source": "receiver",
                                     "observedAt": None, "receivedUplinkMbps": None, "receivedDownlinkMbps": None,
                                     "rttMs": None, "windows": []})
            row["receivedUplinkMbps" if job["direction"] == "ul" else "receivedDownlinkMbps"] = report["receivedMbps"]
            row["windows"].append(report)
            row["observedAt"] = timestamp(min(w["finishedAt"] for w in row["windows"]))
        self._finish_action(journal["id"], accepted=True, installed=True, effectVerified=True,
                            cleanupVerified=True, finishedAt=timestamp(), reports=reports,
                            snapshot_patch={"measurements": list(rows.values()),
                                "observedAt": timestamp(min(r["finishedAt"] for r in reports))})

    async def _recover(self):
        current = self.ledger.current()
        if current["executionOutcome"] is None:
            self._update(executionOutcome="cancelled" if self._cancel.is_set() else "failed",
                         errors=[*current["errors"], "Backend restart interrupted execution; cleanup reconciliation required"])
        await self._cleanup()

    async def _cleanup(self):
        snapshot = self._update(stage="cleaning", cleanupStatus="pending")
        try:
            deadline = self._monotonic() + self.cleanup_timeout
            while not await self.resources.prepare_cleanup(snapshot):
                if self._monotonic() >= deadline:
                    raise RoundRuntimeBlocked("Owned worker or policy release is not yet proven")
                await asyncio.sleep(self.poll_seconds)
            generation = self.resources.current_generation()
            allocations = [a for a in snapshot["actions"] if a["kind"] == "ue_allocation"]
            stop = next((a for a in snapshot["actions"] if a["kind"] == "ue_stop"), None)
            if allocations and snapshot["generation"] is None:
                raise RoundRuntimeBlocked("Allocation write outcome unknown; do not infer ownership after restart")
            if snapshot["generation"] is not None:
                expected = stop.get("generation") if stop and stop.get("accepted") else snapshot["generation"]
                if not generation or generation["generation"] != expected:
                    raise RoundRuntimeBlocked("Native generation changed without a durable round receipt")
                if not stop:
                    stop = action("ue_stop", generation=None)
                    self._action(stop)
                    result = await self.resources.request(dict.fromkeys(SLICES, 0))
                    self._finish_action(stop["id"], accepted=True, generation=result["generation"])
                elif not stop.get("accepted"):
                    raise RoundRuntimeBlocked("Stop request outcome unknown; reconciliation required")
            while self._monotonic() < deadline:
                try:
                    proof = await self.resources.release_proof(self.ledger.current())
                    if not fresh(proof.get("observedAt")):
                        raise RoundRuntimeBlocked("Release proof expired")
                    current = self.ledger.current()
                    self.ledger.complete(current["roundId"], current["sequence"], proof)
                    return
                except Exception as exc:
                    code = exc.code if isinstance(exc, ReleaseProofBlocked) else (
                        "release.incomplete_proof" if isinstance(exc, RoundConflict) else "release.observation_failed")
                    age = exc.proof_age if isinstance(exc, ReleaseProofBlocked) else None
                    # Preserve execution failures; retain only latest fixed
                    # release diagnostic within the existing ledger schema.
                    errors = [item for item in self.ledger.current()['errors']
                              if not item.startswith('Cleanup probe: ')]
                    self._update(errors=[*errors, 'Cleanup probe: ' + code
                        + ('; proofAgeSeconds=' + str(age) if type(age) in (int, float) and math.isfinite(age) else '')])
                    await asyncio.sleep(self.poll_seconds)
            raise RoundRuntimeBlocked("Known owned resource release deadline exceeded")
        except Exception as exc:
            self._update(cleanupStatus="blocked", errors=[*self.ledger.current()["errors"], "Cleanup blocked: " + safe_reason(exc)])
