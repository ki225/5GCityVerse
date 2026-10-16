"""Serial native scenario execution. No synthetic observations or policy fallback.

The UE controller must already be running under its process fence. This worker
owns application admission, not a second native reconciliation loop. Policy
strategies remain disabled until a separately verified actuator is attached.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import math
import logging
import subprocess
import time
from uuid import uuid4

from backend.onprem.scenarios.rounds import RoundConflict, RoundUnavailable, bind_scenarios, slice_counts, validate_round
from backend.onprem.runtime.ue import ENDPOINTS, SLICES, EvidenceUnavailable, seconds, timestamp
from backend.onprem.runtime.kubeadm import TRAFFIC_IMAGE
from backend.onprem.policy.policy import PolicyBlocked
from backend.onprem.policy.policy_traffic import ReceiverWindowBlocked
from backend.onprem.scenarios.calibration import CalibrationAdmission, CalibrationBlocked, PROFILE_ID
from backend.onprem.policy.ai_policy import GROUP_EVENTS
from backend.onprem.policy.group_ai_oracle import validate_oracle_decision


class RoundRuntimeBlocked(RuntimeError):
    pass


class NativeWindowFailure(RoundRuntimeBlocked):
    """Durable, fixed-code diagnostics for one owned receiver window."""
    def __init__(self, phase, reason_code, diagnostic=None):
        super().__init__("Native receiver window failed")
        self.phase, self.reason_code = phase, reason_code
        self.diagnostic = diagnostic


def native_window_reason(exc):
    """Classify only exact local failures; never persist subprocess output."""
    if type(exc) in (PolicyBlocked, ReceiverWindowBlocked):
        return {
            "Scoped traffic command failed; no retry": "traffic.command_failed",
            "Traffic Pod UID changed or is terminating": "traffic.pod_uid_changed",
            "Pinned traffic sidecar is not available": "traffic.sidecar_missing",
            "Fresh native PDU/TUN binding required": "traffic.binding_stale",
            "Traffic sample lost native ownership or failed": "traffic.ownership_or_iperf_failed",
            "iperf did not use the exact UE/N6 binding": "traffic.binding_mismatch",
            "Unexpected traffic direction/protocol": "traffic.direction_mismatch",
            "Incomplete receiver measurement window": "traffic.receiver_window_incomplete",
            "iperf receiver reported an error": "traffic.receiver_report_error",
            "Missing actual receiver summary": "traffic.receiver_summary_missing",
            "Invalid receiver measurements": "traffic.receiver_measurements_invalid",
            "Empty or inconsistent receiver window": "traffic.receiver_empty_or_inconsistent",
            "Missing actual sender summary": "traffic.sender_summary_missing",
            "Invalid actual offered-load measurements": "traffic.sender_measurements_invalid",
        }.get(str(exc), "traffic.policy_blocked")
    if type(exc) is subprocess.TimeoutExpired:
        return "traffic.command_timeout"
    if type(exc) is json.JSONDecodeError:
        return "traffic.result_json_invalid"
    if type(exc) is RoundRuntimeBlocked:
        return {
            "Traffic job no longer owns the immutable round lease": "round.lease_changed",
            "Receiver window identity or request does not match": "traffic.receipt_identity_mismatch",
            "Receiver window requires finite nonnegative measurements": "traffic.receipt_measurements_invalid",
            "Receiver window is stale, future-dated or incomplete": "traffic.receipt_window_invalid",
        }.get(str(exc), "round.guard_rejected")
    if type(exc) is OSError:
        return "traffic.io_error"
    return "traffic.unexpected_failure"


RESIDENT_FRESHNESS_ERRORS = frozenset({
    "Existing UE fleet lacks fresh identity, registration or PDU proof",
    "Existing UE fleet lacks fresh identity, registration, PDU or traffic proof",
})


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


def resident_stable_window(status, created):
    """Use observed network time, not the renewing outage-watchdog checkpoint."""
    try:
        observed = seconds(status.get("observedAt"))
        stable = seconds(status.get("stableSince"))
        return (type(created) in (int, float) and math.isfinite(created)
                and created <= stable <= observed and observed - stable >= 60)
    except (TypeError, ValueError, OverflowError):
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


def validate_window(job, report, *, now=None, maximum_age=15):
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
    if (maximum_age not in (15, 35)
            or not -1 <= now - report["finishedAt"] <= maximum_age
            or not job["duration"] - 2 <= elapsed <= job["duration"] + 30
            or report["packets"] <= report["lostPackets"]
            or report["receivedBytes"] <= 0 or report["receivedMbps"] <= 0
            or report["offeredObservedMbps"] <= 0):
        raise RoundRuntimeBlocked("Receiver window is stale, future-dated or incomplete")


class NativeRoundResources:
    """Production bridge to native collector, exact Pod UIDs and iperf sidecars.

    policy_quiet must check the durable AF journal for unknown/live ownership.
    It is mandatory even for NONE: an earlier uncertain external policy may not
    be hidden by selecting a strategy that creates no additional AF policy.
    """
    subset_leasing_enabled = False

    def __init__(self, controller, traffic, *, policy_quiet, pcf_absence=None, duration=5,
                 offered_mbps=None, concurrency=4):
        if controller.driver is None or not callable(policy_quiet):
            raise ValueError("Native mutation driver and durable policy guard required")
        if type(duration) is not int or not 5 <= duration <= 30:
            raise ValueError("Measurement duration must be 5–30 seconds")
        if type(concurrency) is not int or not 1 <= concurrency <= 8:
            raise ValueError("Traffic concurrency must be 1–8")
        self.controller, self.traffic, self.policy_quiet = controller, traffic, policy_quiet
        self.round_reader = None
        self.control_reader = None
        self.pcf_absence = pcf_absence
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
            # Free-RAN provides independently UID-fenced reads for all four
            # gNBs. Run them concurrently so the oldest observation remains
            # within the 15-second release-proof freshness budget on WSL.
            proof = observe(parallel=True) if getattr(self.controller.driver, "backend", None) == "free-ran-ue" else observe()
        except EvidenceUnavailable:
            raise ReleaseProofBlocked("release.ran_context_unavailable") from None
        expected_source = ("free-ran-ue-gnb-api-ue-count"
                           if getattr(self.controller.driver, "backend", None) == "free-ran-ue"
                           else "native-gnb-nr-cli-ue-count")
        if (not isinstance(proof, dict) or proof.get("source") != expected_source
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
        if not callable(self.pcf_absence):
            raise ReleaseProofBlocked("release.pcf_observation_unavailable")
        # These independent bounded readers share one freshness budget. Preserve
        # their source clocks and drain every future, including failure exits.
        # A serial RAN/process scan after native reads can expire valid evidence.
        pods_observed = time.time()
        pods = self._pods()
        def timed(read):
            started = time.time()
            return read(), started
        with ThreadPoolExecutor(max_workers=5) as pool:
            native_future = pool.submit(self.controller.adapter.observe_release, generation)
            pcf_future = pool.submit(self.pcf_absence, snapshot)
            ran_future = pool.submit(self._ran_context_proof)
            quiet_future = pool.submit(timed, self.policy_quiet)
            traffic_future = pool.submit(timed, lambda: self._traffic_absent(pods))
            evidence, pcf = native_future.result(), pcf_future.result()
            ran = ran_future.result()
            (quiet, quiet_observed), (traffic_absent, traffic_observed) = quiet_future.result(), traffic_future.result()
        if (not isinstance(pcf, dict) or pcf.get('source') != 'native-pcf-known-round'
                or pcf.get('available') is not True or not fresh(pcf.get('observedAt'))
                or pcf.get('globalSmInventoryComplete') is not False):
            logging.getLogger(__name__).warning(
                'PCF baseline evidence rejected shapeValid=%s sourceValid=%s available=%s '
                'fresh=%s knownScopeValid=%s', isinstance(pcf, dict),
                isinstance(pcf, dict) and pcf.get('source') == 'native-pcf-known-round',
                isinstance(pcf, dict) and pcf.get('available') is True,
                isinstance(pcf, dict) and fresh(pcf.get('observedAt')),
                isinstance(pcf, dict) and pcf.get('globalSmInventoryComplete') is False)
            raise ReleaseProofBlocked("release.pcf_observation_unavailable")
        if snapshot is not None:
            scope = pcf.get('scope')
            expected_generation = snapshot.get('generation')
            terminal_proof = snapshot.get('releaseProof')
            exceptional = (isinstance(terminal_proof, dict) and
                (terminal_proof.get('schema') == 'cityverse.gen17-partial-failed-round-release/v1'
                 or terminal_proof.get('operatorAbandon', {}).get('schema')
                    in ('cityverse.gen34-cancelled-operator-release/v1',
                        'cityverse.gen36-cancelled-ai-operator-release/v1')))
            if (not isinstance(scope, dict) or 'roundId' not in scope or 'generation' not in scope
                    or scope['roundId'] != snapshot.get('roundId')
                    or type(scope['generation']) is not type(expected_generation)
                    or scope['generation'] != expected_generation
                    or scope.get('kind') != ('not_created' if expected_generation is None else
                        'verified_exceptional_release' if exceptional else 'known_native_bindings')):
                raise ReleaseProofBlocked("release.pcf_scope_mismatch")
        if pcf.get('knownRoundAbsent') is not True:
            raise ReleaseProofBlocked("release.pcf_policies_remain")
        if evidence.get("generation") != generation or not fresh(evidence.get("observedAt")):
            raise ReleaseProofBlocked("release.snapshot_invalid")
        observed = [seconds(evidence['observedAt']), seconds(pcf['observedAt'])]
        for key in ("ue", "amf", "smf", "upf"):
            source = evidence.get("sources", {}).get(key, {})
            if source.get("available") is not True or not fresh(source.get("observedAt")):
                raise ReleaseProofBlocked("release.source_" + key + "_unavailable")
            observed.append(seconds(source['observedAt']))
        # Native collector retains unresolved known SMF refs and unattributed
        # kernel sessions as rows; even an unregistered row blocks admission.
        if evidence.get("ues") != []:
            raise ReleaseProofBlocked("release.known_resources_remain")
        observed.extend(ran["observed"])
        observed.extend([pods_observed, quiet_observed, traffic_observed])
        owned = [p for p in pods if p["metadata"].get("labels", {}).get("cityverse.io/managed-by") == "onprem-ue-controller"]
        quiet = quiet is True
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
                "pcfPolicyCoverage": deepcopy(pcf),
                "globalSmfInventoryComplete": evidence["sources"]["smf"].get("inventoryComplete") is True}

    async def baseline(self):
        control = self.control_reader() if callable(self.control_reader) else None
        if control and control.get("roundId") and control.get("stage") != "completed":
            raise RoundRuntimeBlocked("Previous round still owns native resources")
        current = self.controller.store.current()
        if current and any(current.get("desired", {}).values()):
            # A persistent fleet is a valid baseline when all round-scoped
            # traffic/policy is absent and the complete resident generation has
            # fresh, internally consistent registration/PDU identity evidence.
            if not await self.prepare_cleanup({"actions": []}):
                return False
            self.lease_generation(current["desired"])
            latest = self.controller.store.current()
            if (not latest or latest.get("generation") != current.get("generation")
                    or latest.get("desired") != current.get("desired")):
                raise RoundRuntimeBlocked("Resident UE generation changed during baseline verification")
            return True
        if current:
            status = self.status()
            zero = dict.fromkeys(SLICES, 0)
            if (current.get("desired") != zero
                    or status.get("generation") != current.get("generation")
                    or status.get("status") != "stopped"
                    or not fresh(status.get("observedAt"))
                    or not resident_stable_window(status, current.get("created"))
                    or status.get("errors")
                    or status.get("perUe") != []
                    or any(status.get(key) != 0 for key in
                           ("allocated", "registered", "pduEstablished", "trafficVerified"))):
                raise RoundRuntimeBlocked("Zero-UE generation lacks fresh stable stopped status")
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

    def reusable_generation(self, counts):
        """Return the current healthy fleet generation, or fail closed.

        Scenario rounds may borrow an already-established fleet but never
        resize it.  Resizing (including zero) remains an explicit UE API
        operation so a round cannot accidentally retire resident UEs.
        """
        current = self.controller.store.current()
        if not current or not any(current.get("desired", {}).values()):
            return None
        if current.get("desired") != counts:
            raise RoundRuntimeBlocked("Existing UE fleet allocation is incompatible with the requested slices")
        status = self.status()
        expected = {item["supi"]: item["slice"] for item in current.get("allocation", [])}
        rows = status.get("perUe", [])
        actual = {row.get("supi"): row.get("slice") for row in rows}
        counters = ("allocated", "registered", "pduEstablished")
        established_at = current.get("lastEstablishedAt")
        if (status.get("generation") != current.get("generation")
                or not fresh(status.get("observedAt"))
                or type(established_at) not in (int, float)
                or not resident_stable_window(status, current.get("created"))
                or status.get("errors")
                or len(actual) != len(rows) or actual != expected
                or any(status.get(key) != len(expected) for key in counters)
                or any(row.get("generation") != current["generation"]
                       or row.get("registered") is not True
                       or row.get("pduEstablished") is not True
                       or not all(row.get(key) for key in ("podUid", "ip", "sessionId", "interface", "upf"))
                       for row in rows)):
            raise RoundRuntimeBlocked("Existing UE fleet lacks fresh identity, registration, PDU or traffic proof")
        return current

    @staticmethod
    def _fleet_identity(row):
        return {key: row.get(key) for key in ("supi", "slice", "generation", "podUid", "ip",
                                               "sessionId", "interface", "upf", "smContextRef",
                                               "pfcpSeid", "dnn", "sst", "sd", "upfEpoch")}

    @classmethod
    def _fleet_digest(cls, generation, rows):
        payload = {"generation": generation,
                   "identities": sorted((cls._fleet_identity(row) for row in rows), key=lambda row: row["supi"])}
        return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    def lease_generation(self, counts):
        """Select an immutable per-slice subset from a fully healthy fleet."""
        current = self.controller.store.current()
        if not current or not any(current.get("desired", {}).values()):
            return None
        if counts != current.get("desired") and not self.subset_leasing_enabled:
            raise RoundRuntimeBlocked("Subset fleet leasing is capability-gated until every traffic and policy guard is lease-aware")
        if any(current["desired"].get(name, 0) < counts.get(name, 0) for name in SLICES):
            raise RoundRuntimeBlocked("Existing UE fleet has insufficient capacity in a requested slice")
        status = self.status()
        expected = {item["supi"]: item["slice"] for item in current.get("allocation", [])}
        rows = status.get("perUe", [])
        actual = {row.get("supi"): row.get("slice") for row in rows}
        established_at = current.get("lastEstablishedAt")
        if (status.get("generation") != current.get("generation") or not fresh(status.get("observedAt"))
                or type(established_at) not in (int, float)
                or not resident_stable_window(status, current.get("created"))
                or status.get("errors") or len(actual) != len(rows) or actual != expected
                or any(status.get(key) != len(expected) for key in ("allocated", "registered", "pduEstablished"))
                or any(row.get("generation") != current["generation"]
                       or row.get("registered") is not True or row.get("pduEstablished") is not True
                       or not all(row.get(key) for key in ("podUid", "ip", "sessionId", "interface", "upf"))
                       for row in rows)):
            raise RoundRuntimeBlocked("Existing UE fleet lacks fresh identity, registration or PDU proof")
        selected = []
        for name in SLICES:
            selected.extend(sorted((row for row in rows if row["slice"] == name), key=lambda row: row["supi"])
                            [:counts.get(name, 0)])
        return {"generation": current["generation"], "fleetDigest": self._fleet_digest(current["generation"], rows),
                "counts": deepcopy(counts), "supis": [row["supi"] for row in selected],
                "identities": [self._fleet_identity(row) for row in selected]}

    def leased_status(self, lease, status):
        if status.get("generation") != lease.get("generation") or not fresh(status.get("observedAt")):
            raise RoundRuntimeBlocked("Leased fleet generation is stale or changed")
        rows = status.get("perUe", [])
        if self._fleet_digest(status["generation"], rows) != lease.get("fleetDigest"):
            raise RoundRuntimeBlocked("Leased fleet identity digest changed")
        by_supi = {row.get("supi"): row for row in rows}
        if len(by_supi) != len(rows) or set(lease.get("supis", [])) - set(by_supi):
            raise RoundRuntimeBlocked("Leased SUPI set is incomplete or duplicated")
        selected = [by_supi[supi] for supi in lease["supis"]]
        if [self._fleet_identity(row) for row in selected] != lease.get("identities"):
            raise RoundRuntimeBlocked("Leased SUPI/PDU identity changed")
        return selected

    async def round_release_proof(self, snapshot):
        """Prove round resources are gone while the borrowed fleet remains."""
        if not await self.prepare_cleanup(snapshot):
            raise ReleaseProofBlocked("release.round_resources_remain")
        current = self.controller.store.current()
        status = self.status()
        lease = snapshot.get("fleetLease")
        zero_workload = snapshot.get("allocation", {}).get("total") == 0
        if zero_workload and not lease:
            if current and sum(current.get("desired", {}).values()):
                resident = self.lease_generation(current["desired"])
                self.leased_status(resident, status)
                return {"trafficStopped": True, "policiesAbsent": True, "rulesRestored": True,
                        "ueLeaseReleased": True, "fleetPreserved": True,
                        "uesReleased": False, "podsAbsent": False,
                        "generation": current["generation"], "observedAt": status["observedAt"],
                        "scope": "zero-workload-round-resources-only",
                        "residentFleetSize": len(resident["supis"])}
            return await self.release_proof(snapshot)
        effective_generation = snapshot.get("generation") or (lease or {}).get("generation")
        rows = self.leased_status(lease, status) if lease else status.get("perUe", [])
        expected_rows = snapshot.get("perUe") or (lease or {}).get("identities", [])
        if not expected_rows and not lease:
            # A failed registration never publishes established PDU identities.
            # Release only this round's resources, retaining its newly allocated
            # fleet for a separate, natively verified zero-UE request.
            allocations = [a for a in snapshot.get("actions", []) if a.get("kind") == "ue_allocation"]
            expected_allocation = {(row["supi"], row["slice"])
                                   for row in (current or {}).get("allocation", [])}
            actual_allocation = {(row.get("supi"), row.get("slice")) for row in rows}
            if (not current or current.get("generation") != effective_generation
                    or status.get("generation") != effective_generation
                    or not fresh(status.get("observedAt")) or status.get("errors")
                    or len(allocations) != 1 or allocations[0].get("accepted") is not True
                    or allocations[0].get("reused") is not False
                    or allocations[0].get("generation") != effective_generation
                    or allocations[0].get("counts") != slice_counts(snapshot["allocation"])
                    or current.get("desired") != allocations[0].get("counts")
                    or len(expected_allocation) != snapshot["allocation"]["total"]
                    or len(rows) != len(actual_allocation) or actual_allocation != expected_allocation
                    or any(row.get("generation") != effective_generation for row in rows)
                    or any(a.get("kind") not in {"ue_allocation", "execution_failure", "adaptive_qer_cleanup"}
                           for a in snapshot.get("actions", []))):
                raise ReleaseProofBlocked("release.fleet_identity_changed")
            return {"trafficStopped": True, "policiesAbsent": True, "rulesRestored": True,
                    "ueLeaseReleased": True, "fleetPreserved": True,
                    "uesReleased": False, "podsAbsent": False,
                    "generation": effective_generation, "observedAt": status["observedAt"],
                    "scope": "pre-established-round-resources-only"}
        expected = {(row["supi"], row["slice"], row["podUid"], row["sessionId"])
                    for row in expected_rows}
        actual = {(row.get("supi"), row.get("slice"), row.get("podUid"), row.get("sessionId"))
                  for row in rows}
        if (not current or current.get("generation") != effective_generation
                or status.get("generation") != effective_generation
                or not fresh(status.get("observedAt"))
                or status.get("errors") or actual != expected):
            raise ReleaseProofBlocked("release.fleet_identity_changed")
        return {"trafficStopped": True, "policiesAbsent": True, "rulesRestored": True,
                "ueLeaseReleased": True, "fleetPreserved": True,
                "uesReleased": False, "podsAbsent": False,
                "generation": effective_generation, "observedAt": status["observedAt"],
                "scope": "round-resources-only"}

    def status(self):
        return self.controller.status()

    def current_generation(self):
        return self.controller.store.current()

    @staticmethod
    def _round_fence(snapshot):
        identities = [{key: row.get(key) for key in ("supi", "slice", "podUid", "sessionId", "ueIp", "tun", "upf")}
                      for row in snapshot.get("perUe", [])]
        return {"roundId": snapshot.get("roundId"), "generation": snapshot.get("generation"),
                "fleetDigest": (snapshot.get("fleetLease") or {}).get("fleetDigest"),
                "supis": sorted(row["supi"] for row in identities), "identities": identities}

    def _owns_round_fence(self, fence):
        if not callable(self.round_reader) or not isinstance(fence, dict):
            return False
        current = self.round_reader()
        if (current.get("roundId") != fence.get("roundId")
                or current.get("generation") != fence.get("generation")
                or current.get("stage") in {"cleaning", "completed"}
                or (current.get("fleetLease") or {}).get("fleetDigest") != fence.get("fleetDigest")):
            return False
        return self._round_fence(current) == fence

    def _guard(self, binding, fence=None):
        if fence is not None and not self._owns_round_fence(fence):
            return False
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
        fence = self._round_fence(snapshot)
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
                               "offered_mbps": self.offered[binding["scenario"]], "duration": self.duration,
                               "roundFence": deepcopy(fence)})
        return result

    async def sample(self, job):
        fence = job.get("roundFence")
        if not self._owns_round_fence(fence):
            raise RoundRuntimeBlocked("Traffic job no longer owns the immutable round lease")
        args = {key: value for key, value in job.items() if key != "roundFence"}
        return await asyncio.to_thread(self.traffic.sample, **args,
                                       guard=lambda binding: self._guard(binding, fence))


class NativeRoundCoordinator:
    """Durable NONE-policy worker; singleton admission is fenced by UEController.

    snapshot() never refreshes observation timestamps. start/cancel/recover are
    asynchronous and must run in the same application event loop.
    """
    capabilities = {"start": True, "staticPolicy": False, "aiPolicy": False,
                    "reason": "NONE uses real native traffic; official policy strategies remain capability-gated"}

    def __init__(self, ledger, resources, *, poll_seconds=2, setup_timeout=900,
                 cleanup_timeout=180, result_seconds=2, verified_max_ues=1,
                 monotonic=time.monotonic, calibration=None, policy_bridge=None, ai_planner=None,
                 group_adapter=None, group_oracle=None, group_ai_planner=None, group_ai_reason=None,
                 capacity_grant=None, capacity_grant_reader=None, adaptive_runtime=None):
        from backend.onprem.scenarios.capacity_promotion import PROMOTION_SCOPE, VerifiedCapacityGrant
        from backend.onprem.agents.startup import UnverifiedAiTrial
        ai_trial = type(capacity_grant) is UnverifiedAiTrial
        promoted = (type(capacity_grant) is VerifiedCapacityGrant
                    and capacity_grant.verified_max_ues == 100
                    and capacity_grant.profile_id == PROFILE_ID
                    and capacity_grant.scope == PROMOTION_SCOPE
                    and all(isinstance(getattr(capacity_grant, key), str)
                            and getattr(capacity_grant, key)
                            for key in ("manifest_sha256", "runtime_fingerprint", "evidence_id")))
        if (type(verified_max_ues) is not int
                or verified_max_ues not in (0, 1, 100)
                or (verified_max_ues == 0 and not (
                    (calibration is not None and isinstance(calibration, CalibrationAdmission)
                     and calibration.enabled and capacity_grant is None
                     and capacity_grant_reader is None and adaptive_runtime is None)
                    or (ai_trial and callable(capacity_grant_reader)
                        and adaptive_runtime is not None
                        and isinstance(calibration, CalibrationAdmission)
                        and not calibration.enabled)))
                or (verified_max_ues == 100 and not promoted)
                or (verified_max_ues == 100 and not callable(capacity_grant_reader))
                or (verified_max_ues == 1 and capacity_grant is not None)):
            raise ValueError("Verified traffic admission requires an exact receipt-backed capacity grant")
        self.capacity_grant = capacity_grant
        self.capacity_grant_reader = capacity_grant_reader
        self.ledger, self.resources = ledger, resources
        if hasattr(self.resources, "round_reader"):
            self.resources.round_reader = self.ledger.current
        if hasattr(self.resources, "control_reader"):
            self.resources.control_reader = self.ledger.batch_control
        self.policy_bridge, self.ai_planner = policy_bridge, ai_planner
        self.group_adapter, self.group_oracle = group_adapter, group_oracle
        self.group_ai_planner = group_ai_planner
        if adaptive_runtime is not None and (verified_max_ues == 100 or ai_trial):
            adaptive_runtime.bind(self.ledger.current)
        self.adaptive_runtime = adaptive_runtime
        self.adaptive_ai_ready = ((verified_max_ues == 100 or ai_trial) and adaptive_runtime is not None
                                  and getattr(adaptive_runtime, "adapter", None) is not None)
        # Dependencies alone do not authorize 500-UE traffic. Keep the public
        # capability closed until admission has an independently verified limit.
        self.group_ai_ready = (verified_max_ues == 500 and all(value is not None for value in
                               (group_adapter, group_oracle, group_ai_planner)))
        self.verified_max_ues = verified_max_ues
        self.calibration = calibration if calibration is not None else CalibrationAdmission()
        if not isinstance(self.calibration, CalibrationAdmission):
            raise ValueError("Trusted operator calibration configuration required")
        self.capabilities = {**type(self).capabilities, **self.calibration.capabilities(),
                              "reason": ("Unverified commissioning: candidate load is not verified capacity; policies remain gated"
                                         if self.calibration.enabled else "NONE verified native profile remains at most 1 UE; policy strategies remain gated")}
        if self.group_ai_ready:
            self.capabilities.update(aiPolicy=True, groupAiPolicy=True,
                                     reason="Frozen-oracle 500-UE group AI providers are commissioned")
        else:
            self.capabilities.update(groupAiPolicy=False,
                                     reason=group_ai_reason or self.capabilities["reason"])
        if self.adaptive_ai_ready:
            self.capabilities.update(aiPolicy=True, verifiedMaxUes=0 if ai_trial else 100,
                                     admissionMaxUes=100,
                                     candidateMaxUes=100 if ai_trial else None,
                                     capacityStatus="unverified_ai_trial" if ai_trial else "receipt_verified",
                                     reason=("Unverified 100-UE AI trial with native QER providers"
                                             if ai_trial else "100-UE adaptive AI and native QER providers commissioned"))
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
        runtime = getattr(self, "adaptive_runtime", None)
        status = getattr(runtime, "status", None)
        if callable(status):
            progress = status()
            if (isinstance(progress, dict) and snapshot.get("roundId") is not None
                    and (progress.get("roundId"), progress.get("generation"))
                    == (snapshot.get("roundId"), snapshot.get("generation"))):
                snapshot["agentRuntime"] = progress
        from backend.onprem.scenarios.rounds import maintenance_pending
        if maintenance_pending(snapshot):
            snapshot["capabilities"].update(start=False, staticPolicy=False, aiPolicy=False,
                                            reason="Maintenance reservation is unresolved")
        return snapshot

    def _maintenance_guard(self):
        from backend.onprem.scenarios.rounds import maintenance_pending
        if maintenance_pending(self.ledger.current()):
            raise RoundConflict("Maintenance reservation is unresolved")

    def _baseline_fences_match(self, round_fence, resident_fence):
        latest_round = self.ledger.current()
        current = getattr(self.resources, "current_generation", lambda: None)()
        latest_resident = None if current is None else (current.get("generation"), current.get("desired"))
        return (tuple(latest_round.get(key) for key in ("roundId", "stage", "sequence")) == round_fence
                and latest_resident == resident_fence)

    async def _pre_reserve_baseline(self, body, total_ues, previous_round):
        """Retry only a stale resident observation before any round is reserved."""
        requested_counts = slice_counts({"baselineUes": body["baselineUes"],
                                         "events": body["events"], "total": total_ues})
        round_fence = tuple(previous_round.get(key) for key in ("roundId", "stage", "sequence"))
        current = getattr(self.resources, "current_generation", lambda: None)()
        resident_fence = None if current is None else (current.get("generation"), deepcopy(current.get("desired")))
        deadline = self._monotonic() + 60
        while True:
            fleet_lease = None
            try:
                lease_generation = getattr(self.resources, "lease_generation", None)
                if total_ues and callable(lease_generation):
                    self._baseline_phase = "resident_lease"
                    resident = self.resources.current_generation()
                    if (resident and any(resident.get("desired", {}).values())
                            and requested_counts != resident.get("desired")
                            and body["strategy"] != "none"
                            and not (body["strategy"] == "ai" and self.adaptive_ai_ready)):
                        raise RoundRuntimeBlocked("Resident subset policy requires the adaptive runtime")
                    fleet_lease = lease_generation(requested_counts)
                elif total_ues:
                    self._baseline_phase = "resident_reuse"
                    reusable = getattr(self.resources, "reusable_generation", None)
                    if callable(reusable):
                        reusable(requested_counts)
                self._baseline_phase = "native_scope"
                clean = await self.resources.baseline()
                if not self._baseline_fences_match(round_fence, resident_fence):
                    raise RoundRuntimeBlocked("Resident admission fence changed during freshness retry")
                if self._monotonic() >= deadline:
                    raise RoundRuntimeBlocked("Resident evidence freshness retry exhausted")
                return fleet_lease, clean, round_fence, resident_fence, deadline
            except RoundRuntimeBlocked as exc:
                if (type(exc) is not RoundRuntimeBlocked or str(exc) not in RESIDENT_FRESHNESS_ERRORS
                        or resident_fence is None):
                    raise
                self._baseline_phase = "resident_freshness_retry"
                if not self._baseline_fences_match(round_fence, resident_fence):
                    raise RoundRuntimeBlocked("Resident admission fence changed during freshness retry") from None
                if self._monotonic() >= deadline:
                    raise RoundRuntimeBlocked("Resident evidence freshness retry exhausted") from None
                await asyncio.sleep(min(self.poll_seconds, 2))

    async def start(self, body):
        body = validate_round(body)
        async with self._lock:
            self._maintenance_guard()
            replay = self.ledger.replay_request(body)
            if replay is not None:
                return replay
            current = self.ledger.current()
            # The ledger checks duplicate fingerprints before baseline gating.
            if current.get("requestId") == body["requestId"]:
                return self.ledger.reserve(body, baseline_verified=False, capabilities=self.capabilities)
            if current["roundId"] and current["stage"] != "completed":
                raise RoundConflict("Previous round still owns reserved resources")
            total_ues = body["baselineUes"] + sum(body["events"].values())
            group_ai = body["strategy"] == "ai" and total_ues == 500
            adaptive_ai = body["strategy"] == "ai" and 1 <= total_ues <= 100
            if adaptive_ai and self.adaptive_ai_ready:
                try:
                    current_grant = await asyncio.to_thread(self.capacity_grant_reader)
                except Exception:
                    raise RoundUnavailable("AI startup evidence is unavailable") from None
                if current_grant != self.capacity_grant:
                    raise RoundUnavailable("AI startup evidence changed")
            if body["strategy"] != "none" and ((group_ai and not self.group_ai_ready)
                    or (adaptive_ai and not self.adaptive_ai_ready)
                    or (not group_ai and not adaptive_ai and (self.policy_bridge is None
                        or self.capabilities.get(body["strategy"] + "Policy") is not True
                        or (body["strategy"] == "ai" and self.ai_planner is None)))):
                raise RoundUnavailable("Official policy strategy capability is not enabled")
            try:
                if body["strategy"] == "none":
                    self.calibration.admit(total_ues=total_ues, strategy="none", profile_id=PROFILE_ID)
                elif not group_ai and not adaptive_ai and total_ues != 2:
                    raise CalibrationBlocked("Commissioned policy scope requires exactly two UEs")
                elif group_ai and (self.verified_max_ues != 500 or body["baselineUes"] != 0):
                    raise CalibrationBlocked("Commissioned group AI requires the exact 500-UE event profile")
            except CalibrationBlocked as exc:
                raise RoundConflict("Requested traffic concurrency exceeds the verified native profile or operator commissioning limit") from exc
            self._baseline_phase = "admission"
            try:
                fleet_lease, clean, round_fence, resident_fence, deadline = await self._pre_reserve_baseline(body, total_ues, current)
                if not self._baseline_fences_match(round_fence, resident_fence):
                    raise RoundRuntimeBlocked("Resident admission fence changed during freshness retry")
                if self._monotonic() >= deadline:
                    raise RoundRuntimeBlocked("Resident evidence freshness retry exhausted")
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
                    "Native admission blocked phase=resource_baseline subphase=%s reasonCode=%s errorType=%s",
                    self._baseline_phase,
                    (exc.code if type(exc) is ReleaseProofBlocked and
                     isinstance(exc.code, str) and exc.code.startswith("release.") else
                     "resident_freshness_timeout" if type(exc) is RoundRuntimeBlocked and
                     str(exc) == "Resident evidence freshness retry exhausted" else
                     "resident_fence_changed" if type(exc) is RoundRuntimeBlocked and
                     str(exc) == "Resident admission fence changed during freshness retry" else "blocked"),
                    error_type)
                raise RoundUnavailable("Fresh known-scope resource baseline is unavailable") from None
            snapshot = self.ledger.reserve(body, baseline_verified=clean, capabilities=self.capabilities,
                                           fleet_lease=fleet_lease)
            if snapshot["stage"] == "completed" or snapshot["roundId"] != self.ledger.current()["roundId"]:
                return snapshot
            if group_ai:
                mix = self._oracle_mix(body["events"])
                self._action(action("frozen_group_oracle", sha256=self.group_oracle.sha256,
                                    mixId=mix["mixId"], artifactId=self.group_oracle.artifact["artifactId"],
                                    accepted=True))
                snapshot = self.ledger.current()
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
                existing = ({"generation": snapshot["fleetLease"]["generation"]}
                            if snapshot.get("fleetLease") else None)
                reusable = getattr(self.resources, "reusable_generation", None)
                if existing is None and callable(reusable):
                    existing = reusable(intent["counts"])
                result = existing or await self.resources.request(intent["counts"])
                self._finish_action(intent["id"], accepted=True, generation=result["generation"],
                                    reused=existing is not None,
                                    snapshot_patch={"generation": result["generation"], "stage": "registering"})
                await self._established()
                await self._measure("measuring_baseline")
                if (snapshot.get("strategy") == "ai" and 1 <= snapshot["allocation"]["total"] <= 100):
                    outcomes, publication = await self.adaptive_runtime.run(self)
                elif snapshot.get("strategy") == "none":
                    self._action({**action("no_additional_policy"), "requested": False,
                                  "reason": "Existing four slices and baseline core QoS are unchanged"})
                else:
                    await self._apply_policy()
                if not (snapshot.get("strategy") == "ai" and 1 <= snapshot["allocation"]["total"] <= 100):
                    publication = await self._measure("measuring_result")
                if snapshot.get("strategy") == "ai" and snapshot["allocation"]["total"] == 500:
                    self._verify_group_effect()
            else:
                self._action({**action("zero_workload"), "requested": False,
                              "reason": "No UE, traffic worker or AI action started"})
            self._check_cancel()
            if snapshot["allocation"]["total"]:
                if publication is not None:
                    self.ledger.publish_batch_results(publication)
                else:
                    self._update(stage="results_ready", executionOutcome="passed")
                if (snapshot.get("strategy") == "ai" and 1 <= snapshot["allocation"]["total"] <= 100):
                    self._action(action("adaptive_ai_outcomes", outcomes=outcomes,
                                        accepted=True, cleanupVerified=True))
                await asyncio.sleep(self.result_seconds)
            else:
                # There is no measurement result or UE generation for zero work.
                self._update(executionOutcome="passed")
        except Exception as exc:
            self._record_execution_failure(exc)
        finally:
            await self._cleanup()

    async def _apply_policy(self):
        """Plan and execute only through the injected commissioned bridge.

        Every externally meaningful identity is journaled before the next phase;
        bridge guards retain authority over freshness, ownership and evidence.
        """
        snapshot = self.ledger.current()
        strategy = snapshot["strategy"]
        if strategy == "ai" and snapshot["allocation"]["total"] == 500:
            return await self._apply_group_policy(snapshot)
        candidates = await asyncio.to_thread(self.policy_bridge.candidates, snapshot)
        if not candidates:
            raise PolicyBlocked("No independently commissioned policy candidate")
        if strategy == "static":
            proposal = await asyncio.to_thread(
                self.policy_bridge.static_proposal, snapshot, candidates[0]["supi"])
            model_result = None
        else:
            model_result = await asyncio.to_thread(self.ai_planner.plan, snapshot, candidates)
            proposal = model_result["decision"]
        planned = action("policy_plan", strategy=strategy, snapshot=deepcopy(proposal["snapshot"]),
                         candidateIds=deepcopy(proposal["candidateIds"]), applied=False)
        if model_result is not None:
            planned.update(provider="openai", model=model_result["model"],
                           responseId=model_result["responseId"], status=model_result["status"])
        self._action(planned)
        views = await asyncio.to_thread(self.policy_bridge.apply, snapshot, proposal,
                                        strategy=strategy, model_result=model_result)
        if not views:
            self._finish_action(planned["id"], accepted=True, applied=False, noOp=True)
            return
        if len(views) != 1 or not views[0].get("resourceUri"):
            raise PolicyBlocked("Policy create outcome is not durably owned")
        view = views[0]
        self._finish_action(planned["id"], accepted=view.get("accepted") is True, applied=True,
                            policyActionId=view["id"], ownedResourceUri=view["resourceUri"],
                            snapshot_patch={"policyRevision": view["policyRevision"]})
        installed = await asyncio.to_thread(self.policy_bridge.observe_installation, view["id"])
        if installed.get("installed") is not True:
            raise PolicyBlocked("Native policy installation is unverified")
        effected = await asyncio.to_thread(self.policy_bridge.verify_effect, view["id"])
        if effected.get("effectVerified") is not True:
            raise PolicyBlocked("Native policy effect is unverified")
        self._finish_action(planned["id"], installed=True, effectVerified=True,
                            policyEvidence=deepcopy(effected))

    def _oracle_mix(self, event_counts):
        matches = [row for row in self.group_oracle.artifact["rounds"]
                   if row["eventCounts"] == event_counts]
        if len(matches) != 1:
            raise RoundConflict("Requested event mix is absent or ambiguous in the frozen oracle")
        return matches[0]

    def _group_ai_snapshot(self, snapshot):
        commissioning = [row for row in snapshot["actions"] if row.get("kind") == "frozen_group_oracle"]
        if len(commissioning) != 1 or commissioning[0].get("sha256") != self.group_oracle.sha256:
            raise PolicyBlocked("Frozen group oracle is missing or changed")
        baseline = deepcopy(snapshot.get("measurements", []))
        groups = [{"eventId": event, "supis": sorted(row["supi"] for row in snapshot["perUe"]
                   if row.get("scenario") == event)} for event in GROUP_EVENTS]
        mix_id = commissioning[0]["mixId"]
        enriched = []
        owners = {row["supi"]: row for row in snapshot["perUe"]}
        for row in baseline:
            owner = owners.get(row.get("supi"), {})
            enriched.append({**row, "eventId": owner.get("scenario"), "upfEpoch": owner.get("upfEpoch"),
                             "roundId": snapshot["roundId"], "generation": snapshot["generation"],
                             "sequence": snapshot["sequence"], "policyRevision": snapshot["policyRevision"]})
        canonical = lambda value: hashlib.sha256(json.dumps(value, sort_keys=True,
            separators=(",", ":")).encode()).hexdigest()
        observed = min((row.get("observedAt") for row in enriched if row.get("observedAt")), default=None)
        result = {**deepcopy(snapshot), "baselineComplete": len(enriched) == 500,
                  "capabilities": {**self.capabilities, "aiPolicy": self.group_ai_ready},
                  "frozenOracle": {"sha256": self.group_oracle.sha256, "mixId": mix_id},
                  "eventGroups": groups, "baselineDigest": canonical(enriched),
                  "evidenceEpochDigest": canonical(sorted((row.get("supi"), row.get("upfEpoch"))
                                                           for row in enriched)),
                  "observedAt": observed,
                  "maxEvidenceAgeSeconds": self.group_oracle.artifact["maxEvidenceAgeSeconds"]}
        aggregates = [a for a in snapshot["actions"] if a.get("kind") == "traffic_aggregate"
                      and a.get("stage") == "measuring_baseline"]
        result["collectionDurationSeconds"] = (max(a["effectiveFinishedAt"] for a in aggregates)
                                                - min(a["effectiveStartedAt"] for a in aggregates)) if aggregates else 0
        result["groupBaseline"] = [{"eventId": event, "ueCount": len([r for r in enriched if r["eventId"] == event])}
            | {metric: sum(r[metric] for r in enriched if r["eventId"] == event) /
               len([r for r in enriched if r["eventId"] == event])
               for metric in ("receivedUplinkMbps", "receivedDownlinkMbps", "rttMs", "lossPercent")}
            for event in GROUP_EVENTS]
        return result, enriched

    async def _apply_group_policy(self, snapshot):
        ai_snapshot, baseline = self._group_ai_snapshot(snapshot)
        oracle_result = self.group_oracle.evaluate(ai_snapshot, baseline, now=time.time())
        mix = self.group_oracle.mix(ai_snapshot["frozenOracle"]["mixId"])
        groups = {row["eventId"]: row["supis"] for row in ai_snapshot["eventGroups"]}
        candidates = []
        for candidate in mix["candidates"]:
            partition = self.group_oracle.partition(mix["mixId"], candidate["event"], groups[candidate["event"]])
            candidates.append({"id": candidate["id"], "operation": "apply_group_qer",
                "eventId": candidate["event"], "profileId": candidate["profileId"], "verified": True,
                **partition})
        before = {k: ai_snapshot[k] for k in ("roundId", "generation", "sequence", "policyRevision")}
        model_result = await asyncio.to_thread(self.group_ai_planner.plan, ai_snapshot, candidates)
        current = self.ledger.current()
        if any(current.get(k) != value for k, value in before.items()):
            raise PolicyBlocked("Group AI snapshot was superseded during model execution")
        decision = model_result["decision"]
        validate_oracle_decision(decision, oracle_result)
        planned = action("group_policy_plan", strategy="ai", snapshot=deepcopy(decision["snapshot"]),
                         candidateId=decision["candidateId"], provider="openai", model=model_result["model"],
                         responseId=model_result["responseId"], status=model_result["status"],
                         installed=False, effectVerified=False)
        self._action(planned)
        if decision["candidateId"] is None:
            self._finish_action(planned["id"], accepted=True, noOp=True)
            return
        selected = next(row for row in candidates if row["id"] == decision["candidateId"])
        objective = mix["objectives"][selected["eventId"]]
        relevant = set(selected["treatmentSupis"]) | set(selected["holdoutSupis"])
        if selected["eventId"] in {"typhoon", "medical"}:
            peer = "medical" if selected["eventId"] == "typhoon" else "typhoon"
            relevant.update(groups[peer])
        self._finish_action(planned["id"], effectBaseline=[row for row in baseline if row["supi"] in relevant],
                            effectObjective=deepcopy(objective), effectThresholds=deepcopy(oracle_result["effectThresholds"]),
                            treatmentSupis=deepcopy(selected["treatmentSupis"]),
                            holdoutSupis=deepcopy(selected["holdoutSupis"]), eventId=selected["eventId"])
        newest = self.ledger.current()
        receipt = await asyncio.to_thread(self.group_adapter.execute, newest,
            event_id=selected["eventId"], treatment_supis=selected["treatmentSupis"],
            holdout_supis=selected["holdoutSupis"], profile_id=selected["profileId"])
        if (not isinstance(receipt, dict) or receipt.get("state") != "installed"
                or receipt.get("installed") is not True
                or not isinstance(receipt.get("id"), str) or not receipt["id"]
                or receipt.get("roundId") != newest["roundId"]):
            raise PolicyBlocked("Group policy installation is incomplete or quarantined")
        self._finish_action(planned["id"], accepted=True, installed=True,
                            effectVerified=False, policyActionId=receipt["id"],
                            installEvidence=deepcopy(receipt))

    def _verify_group_effect(self):
        snapshot = self.ledger.current()
        matches = [row for row in snapshot["actions"] if row.get("kind") == "group_policy_plan"
                   and row.get("installed") is True and not row.get("noOp")]
        if len(matches) != 1:
            return
        planned = matches[0]
        baseline = {row.get("supi"): row for row in planned.get("effectBaseline", [])}
        result = {row.get("supi"): row for row in snapshot.get("measurements", [])}
        metric = planned.get("effectObjective", {}).get("metric")
        direction = planned.get("effectObjective", {}).get("direction")
        thresholds = planned.get("effectThresholds", {})
        treatment, holdout = planned.get("treatmentSupis", []), planned.get("holdoutSupis", [])
        def mean(group, rows):
            values = [rows.get(supi, {}).get(metric) for supi in group]
            if not values or any(type(value) not in (int, float) or not math.isfinite(value) for value in values):
                raise ValueError
            return sum(values) / len(values)
        def improvement(group):
            before, after = mean(group, baseline), mean(group, result)
            sign = 1 if direction == "increase" else -1
            return sign * (after - before) / max(abs(before), 1e-9) * 100
        status, evidence = "unknown", {}
        try:
            target = improvement(treatment)
            control = improvement(holdout)
            regressed = control < -thresholds["holdoutTolerancePercent"]
            peer_change = None
            if planned.get("eventId") in {"typhoon", "medical"}:
                peer = "medical" if planned["eventId"] == "typhoon" else "typhoon"
                peer_supis = [supi for supi, row in baseline.items() if row.get("eventId") == peer]
                peer_change = improvement(peer_supis)
                regressed = regressed or abs(peer_change) > thresholds["sameSliceTolerancePercent"]
            status = ("regressed" if regressed else "effect_verified"
                      if target >= thresholds["minimumImprovementPercent"] else "no_effect")
            evidence = {"metric": metric, "treatmentImprovementPercent": target,
                        "holdoutChangePercent": control, "sameSliceChangePercent": peer_change}
        except (KeyError, TypeError, ValueError, ZeroDivisionError):
            pass
        self._finish_action(planned["id"], effectStatus=status,
                            effectVerified=status == "effect_verified", effectEvidence=evidence)
        if status != "effect_verified":
            raise PolicyBlocked("Installed group policy did not pass the frozen N6 effect gate")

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
                leased = (self.resources.leased_status(snapshot["fleetLease"], status)
                          if snapshot.get("fleetLease") and hasattr(self.resources, "leased_status") else status.get("perUe", []))
                counts = ({key: sum(row.get(key) is True for row in leased)
                           for key in ("registered", "pduEstablished", "trafficVerified")}
                          | {"allocated": len(leased)})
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
                if status.get("status") == "established" or snapshot.get("fleetLease"):
                    required_counts = ("allocated", "registered", "pduEstablished") if snapshot.get("fleetLease") else tuple(counts)
                    if (not fresh(status.get("observedAt"))
                            or (not snapshot.get("fleetLease") and (not status.get("stableSince")
                                or seconds(status["observedAt"]) - seconds(status["stableSince"]) < 60))
                            or any(counts[key] != snapshot["allocation"]["total"] for key in required_counts)):
                        raise RoundRuntimeBlocked("Native 60-second identity gate is incomplete")
                    bindings = bind_scenarios(snapshot["allocation"], leased)
                    if any((not snapshot.get("fleetLease") and row.get("trafficVerified") is not True)
                           or not all(row.get(k) for k in ("podUid", "ip", "sessionId", "interface", "upf"))
                           for row in bindings):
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
            return await self._measure_batch(stage, snapshot)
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
                try:
                    self._check_cancel()
                    report = await self.resources.sample(job)
                    self._check_cancel()
                except Exception as exc:
                    raise NativeWindowFailure("native_sample", native_window_reason(exc),
                                              exc.diagnostic if type(exc) is ReceiverWindowBlocked else None) from None
                try:
                    validate_window(job, report)
                except Exception as exc:
                    raise NativeWindowFailure("receipt_validation", native_window_reason(exc)) from None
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
                try:
                    self._update(measurements=list(rows.values()),
                                 observedAt=timestamp(min(w["finishedAt"] for row in rows.values() for w in row["windows"])))
                except Exception as exc:
                    raise NativeWindowFailure("receipt_persistence", native_window_reason(exc)) from None
                return report
        results = await asyncio.gather(*(sample(job) for job in jobs), return_exceptions=True)
        # gather drains every bounded process before cleanup, even after cancel.
        if any(isinstance(r, BaseException) for r in results):
            diagnostics = []
            for job, result in zip(jobs, results):
                if not isinstance(result, BaseException):
                    continue
                entry = {"direction": job["direction"], "port": job["port"],
                         "phase": result.phase if type(result) is NativeWindowFailure else "worker",
                         "reasonCode": result.reason_code if type(result) is NativeWindowFailure else "traffic.unexpected_failure"}
                if type(result) is NativeWindowFailure and result.diagnostic is not None:
                    entry["receiverWindow"] = result.diagnostic
                diagnostics.append(entry)
            self._finish_action(journal["id"], failureDiagnostics=diagnostics, finishedAt=timestamp())
            raise RoundRuntimeBlocked("One or more actual receiver windows failed")
        # A later DL/queued UE can outlive an earlier UL's freshness budget.
        now = time.time()
        for job, report in zip(jobs, results):
            try:
                validate_window(job, report, now=now)
            except Exception as exc:
                self._finish_action(journal["id"], failureDiagnostics=[{
                    "direction": job["direction"], "port": job["port"],
                    "phase": "joint_freshness", "reasonCode": native_window_reason(exc)}],
                    finishedAt=timestamp())
                raise RoundRuntimeBlocked("One or more actual receiver windows failed") from None
        self._finish_action(journal["id"], accepted=True, installed=True, effectVerified=True,
                            finishedAt=timestamp(), reports=results)

    async def _measure_batch(self, stage, snapshot):
        if snapshot["allocation"]["total"] >= 50:
            return await self._measure_batch_shards(stage, snapshot)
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
        return self.ledger.finish_batch_action(snapshot['roundId'], snapshot['generation'], journal['id'],
            token=journal['token'], jobs=jobs, stage=stage, reports=reports,
            finished_at=timestamp(), measurements=list(rows.values()),
            observed_at=timestamp(min(r['finishedAt'] for r in reports)))

    async def _measure_batch_shards(self, stage, snapshot):
        journals = []
        def reserve(token, bindings, jobs, rates, budget, *, workload, shard_index, shard_count,
                    detached_reservation=None):
            self._check_cancel()
            if (shard_index != len(journals) or not 2 <= shard_count <= 10
                    or any(item.get("shardCount") != shard_count for item in journals)):
                raise RoundRuntimeBlocked("Batch shard reservation order or count changed")
            journal = action("traffic_window", stage=stage, mode="batch", token=token,
                             bindings=bindings, jobs=jobs, offeredBySupi=rates,
                             aggregateKbps=budget, workload=deepcopy(workload),
                             cleanupVerified=False, shardIndex=shard_index, shardCount=shard_count)
            if detached_reservation is not None:
                # The provider validates the complete schema against its typed
                # jobs before this callback. Preserve it byte-for-byte in the
                # same atomic action reservation; never add it after dispatch.
                journal["executionMode"] = "detached-shard-v1"
                journal["detachedReservation"] = deepcopy(detached_reservation)
            self._action(journal)
            journals.append(journal)
            return True
        try:
            result = await self.resources.batch.sample_shards(
                snapshot, reserve, cancelled=self._cancel.is_set)
        except Exception:
            self._check_cancel()
            raise
        self._check_cancel()  # sample_shards drains every submitted worker before returning.
        action_ids = result.get("shardActionIds")
        receipts = result.get("shardReceipts")
        jobs, reports, aggregate = result.get("jobs"), result.get("reports"), result.get("aggregate")
        if (not journals or not isinstance(action_ids, list) or action_ids != [row["id"] for row in journals]
                or not isinstance(receipts, list) or len(receipts) != len(journals)
                or result.get("cleanupVerified") is not True or not isinstance(jobs, list)
                or not isinstance(reports, list) or len(jobs) != len(reports)
                or result.get("workload") != journals[0].get("workload")
                or not isinstance(aggregate, dict)):
            raise RoundRuntimeBlocked("Sharded batch receipt lacks exact durable ownership and cleanup")
        for index, (journal, receipt) in enumerate(zip(journals, receipts)):
            if (receipt != {"actionId": journal["id"], "token": journal["token"],
                            "shardIndex": index, "cleanupVerified": True}
                    or journal["jobs"] != jobs[sum(len(row["jobs"]) for row in journals[:index]):
                                                   sum(len(row["jobs"]) for row in journals[:index + 1])]):
                raise RoundRuntimeBlocked("Sharded batch action receipt changed")
        owners = {row["supi"]: row for row in snapshot["perUe"]}
        expected = {(supi, direction) for supi in owners for direction in ("ul", "dl")}
        if (len(jobs) != len(expected) or {(job.get("supi"), job.get("direction")) for job in jobs} != expected
                or aggregate.get("flowCount") != len(expected)
                or aggregate.get("source") != "native-iperf3-receiver"):
            raise RoundRuntimeBlocked("Sharded batch must cover every owned UE in both directions")
        rows, now = {}, time.time()
        for job, report in zip(jobs, reports):
            owner = owners.get(job.get("supi"))
            if owner is None:
                raise RoundRuntimeBlocked("Sharded batch contains an unowned UE")
            binding = {**owner, "ip": owner["ueIp"], "generation": snapshot["generation"]}
            if (job.get("generation") != snapshot["generation"] or job.get("ue_ip") != owner["ueIp"]
                    or job.get("session_id") != owner["sessionId"] or job.get("ue_uid") != owner["podUid"]
                    or job.get("tun") != owner["tun"] or job.get("upf_name") != owner["upf"]
                    or any(job.get(k) != owner.get(v) for k, v in (("sm_context_ref", "smContextRef"),
                        ("pfcp_seid", "pfcpSeid"), ("upf_epoch", "upfEpoch"), ("dnn", "dnn"),
                        ("sst", "sst"), ("sd", "sd")))):
                raise RoundRuntimeBlocked("Sharded batch receipt belongs to another native PDU")
            validate_window({"binding": binding, "direction": job["direction"],
                             "receiver_uid": job["receiver_uid"], "endpoint": job["endpoint"],
                             "port": job["port"], "duration": job["duration"],
                             "offered_mbps": job["offered_kbps"] / 1000}, report,
                            now=now, maximum_age=35)
            row = rows.setdefault(job["supi"], {k: owner[k] for k in
                                  ("supi", "scenario", "sessionId", "podUid", "ueIp", "tun", "upf")}
                                  | {"roundId": snapshot["roundId"], "generation": snapshot["generation"],
                                     "policyRevision": snapshot["policyRevision"], "source": "receiver",
                                     "upfEpoch": owner.get("upfEpoch"), "observedAt": None,
                                     "receivedUplinkMbps": None, "receivedDownlinkMbps": None,
                                     "rttMs": None, "lossPercent": None, "windows": []})
            row["receivedUplinkMbps" if job["direction"] == "ul" else "receivedDownlinkMbps"] = report["receivedMbps"]
            row["windows"].append(report)
            row["observedAt"] = timestamp(min(window["finishedAt"] for window in row["windows"]))
        return self.ledger.finish_batch_shards(
            snapshot["roundId"], snapshot["generation"], action_ids, stage=stage, jobs=jobs,
            reports=reports, shard_receipts=receipts, aggregate=aggregate, finished_at=timestamp(),
            measurements=list(rows.values()),
            observed_at=timestamp(aggregate["effectiveFinishedAt"]))

    async def _recover(self):
        current = self.ledger.current()
        if current["executionOutcome"] is None:
            self._update(executionOutcome="cancelled" if self._cancel.is_set() else "failed",
                         errors=[*current["errors"], "Backend restart interrupted execution; cleanup reconciliation required"])
        await self._cleanup()

    async def _cleanup_group_policy(self, snapshot):
        if (snapshot.get("strategy") == "ai"
                and 1 <= snapshot.get("allocation", {}).get("total", 0) <= 100):
            cleanup = next((a for a in snapshot["actions"]
                            if a.get("kind") == "adaptive_qer_cleanup"), None)
            if cleanup is None:
                cleanup = action("adaptive_qer_cleanup", cleanupVerified=False,
                                 reconciliationRequired=True)
                self._action(cleanup)
            adapter = getattr(self.adaptive_runtime, "adapter", None)
            if adapter is None:
                raise RoundRuntimeBlocked("Adaptive QER journal is unavailable")
            try:
                result = await asyncio.to_thread(adapter.cleanup, snapshot["roundId"])
                records = result.get("actions") if isinstance(result, dict) else None
                if (result.get("roundId") != snapshot["roundId"]
                        or result.get("cleanupVerified") is not True
                        or not isinstance(records, list)
                        or any(r.get("state") != "restored" for r in records)):
                    raise RoundRuntimeBlocked("Adaptive QER restoration is unverified")
            except Exception:
                self._finish_action(cleanup["id"], cleanupVerified=False,
                                    reconciliationRequired=True)
                raise RoundRuntimeBlocked("Adaptive QER restoration requires reconciliation") from None
            self._finish_action(cleanup["id"], cleanupVerified=True,
                                reconciliationRequired=False,
                                policyActionIds=sorted(r["id"] for r in records))
            return
        planned = [a for a in snapshot["actions"] if a.get("kind") == "group_policy_plan"
                   and a.get("candidateId") is not None]
        if not planned and (self.group_adapter is None or snapshot.get("strategy") != "ai"):
            return
        cleanup = next((a for a in snapshot["actions"] if a.get("kind") == "group_policy_cleanup"), None)
        if cleanup is None:
            cleanup = action("group_policy_cleanup", cleanupState="intent",
                             cleanupVerified=False, reconciliationRequired=True)
            self._action(cleanup)  # Durable cleanup intent precedes adapter reconciliation.
        if self.group_adapter is None:
            self._finish_action(cleanup["id"], accepted=False, cleanupState="quarantined",
                                cleanupVerified=False, reconciliationRequired=True)
            raise RoundRuntimeBlocked("Group QER journal is unavailable; reconciliation required")
        try:
            result = await asyncio.to_thread(self.group_adapter.cleanup, snapshot["roundId"])
            actions = result.get("actions") if isinstance(result, dict) else None
            expected_ids = [a.get("policyActionId") for a in planned]
            actual_ids = [a.get("id") for a in actions] if isinstance(actions, list) else []
            if (not isinstance(result, dict) or result.get("roundId") != snapshot["roundId"]
                    or result.get("cleanupVerified") is not True or not isinstance(actions, list)
                    or any(not isinstance(identifier, str) or not identifier for identifier in expected_ids)
                    or len(expected_ids) != len(set(expected_ids))
                    or set(actual_ids) != set(expected_ids) or len(actual_ids) != len(set(actual_ids))
                    or any(not isinstance(a, dict) or a.get("state") != "restored"
                           or not isinstance(a.get("id"), str) for a in actions)
                    ):
                raise RoundRuntimeBlocked("Group QER cleanup requires reconciliation")
        except Exception:
            self._finish_action(cleanup["id"], accepted=False, cleanupState="quarantined",
                                cleanupVerified=False, reconciliationRequired=True)
            raise RoundRuntimeBlocked("Group QER cleanup requires reconciliation") from None
        self._finish_action(cleanup["id"], accepted=True, cleanupState="restored",
                            cleanupVerified=True, reconciliationRequired=False,
                            policyActionIds=sorted(a["id"] for a in actions))

    async def _cleanup(self):
        snapshot = self._update(stage="cleaning", cleanupStatus="pending")
        try:
            deadline = self._monotonic() + self.cleanup_timeout
            await self._cleanup_group_policy(snapshot)
            policy_actions = [a for a in snapshot["actions"] if a.get("kind") == "policy_plan" and a.get("applied")]
            if policy_actions:
                cleanup = next((a for a in snapshot["actions"] if a.get("kind") == "policy_cleanup"), None)
                if cleanup is None:
                    cleanup = action("policy_cleanup", policyActionIds=[a["policyActionId"] for a in policy_actions])
                    self._action(cleanup)
                    results = await asyncio.to_thread(self.policy_bridge.delete_owned, snapshot["roundId"])
                    if any(row.get("cleanupState") != "released" for row in results):
                        self._finish_action(cleanup["id"], accepted=False, outcomeUnknown=True)
                        raise RoundRuntimeBlocked("Owned policy deletion requires reconciliation")
                    self._finish_action(cleanup["id"], accepted=True, cleanupVerified=True,
                                        policies=deepcopy(results))
                elif cleanup.get("accepted") is not True:
                    raise RoundRuntimeBlocked("Policy cleanup outcome unknown; never retry blindly")
            while not await self.resources.prepare_cleanup(snapshot):
                if self._monotonic() >= deadline:
                    raise RoundRuntimeBlocked("Owned worker or policy release is not yet proven")
                await asyncio.sleep(self.poll_seconds)
            generation = self.resources.current_generation()
            allocations = [a for a in snapshot["actions"] if a["kind"] == "ue_allocation"]
            stop = next((a for a in snapshot["actions"] if a["kind"] == "ue_stop"), None)
            if allocations and snapshot["generation"] is None and not snapshot.get("fleetLease"):
                zero = dict.fromkeys(SLICES, 0)
                allocation = allocations[0] if len(allocations) == 1 else None
                try:
                    generation_created = generation.get("created") if isinstance(generation, dict) else None
                    requested_at = seconds(allocation.get("requestedAt")) if allocation else None
                except (TypeError, ValueError, OverflowError):
                    generation_created = requested_at = None
                unwritten = (allocation is not None
                    and allocation.get("requested") is True
                    and allocation.get("accepted") is False
                    and allocation.get("installed") is False
                    and allocation.get("effectVerified") is False
                    and allocation.get("generation") is None
                    and allocation.get("reconciliation") in (None, "native_write_not_observed")
                    and isinstance(generation, dict)
                    and type(generation.get("generation")) is int
                    and generation["generation"] > 0
                    and generation.get("desired") == zero
                    and type(generation_created) in (int, float)
                    and math.isfinite(generation_created)
                    and type(requested_at) in (int, float)
                    and math.isfinite(requested_at)
                    and generation_created < requested_at)
                if not unwritten:
                    raise RoundRuntimeBlocked("Allocation write outcome unknown; do not infer ownership after restart")
                if allocation.get("reconciliation") is None:
                    self._finish_action(allocation["id"], reconciliation="native_write_not_observed",
                                        reconciledAt=timestamp())
                proof = await self.resources.release_proof(self.ledger.current())
                required = ("trafficStopped", "policiesAbsent", "rulesRestored", "uesReleased", "podsAbsent")
                latest = self.resources.current_generation()
                if (not isinstance(latest, dict)
                        or any(latest.get(key) != generation.get(key)
                               for key in ("generation", "desired", "created"))
                        or any(proof.get(key) is not True for key in required)
                        or not fresh(proof.get("observedAt"))):
                    raise RoundRuntimeBlocked("Unwritten allocation requires fresh full release proof")
                current = self.ledger.current()
                self.ledger.complete(current["roundId"], current["sequence"], proof)
                return
            persistent_release = getattr(self.resources, "round_release_proof", None)
            if snapshot["generation"] is not None and not callable(persistent_release):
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
                    proof = (await persistent_release(self.ledger.current()) if callable(persistent_release)
                             else await self.resources.release_proof(self.ledger.current()))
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
