"""Default-off native batch provider with durable exact-token recovery.

No caller-supplied shell or evidence. Public status identities originate in the
native collector; remote worker execution begins only after the round journal
contains the full immutable job set. Enabling this does not raise admission.
"""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from dataclasses import asdict
import json
import math
import re
import subprocess
import time
from uuid import uuid4

from backend.onprem.scenarios.batch_traffic import (BATCH_ERROR_CODES, BatchTraffic, LEGACY_PROFILE, SHARD_PROFILE,
    aggregate_shards, build_jobs, build_shards, reduce_evidence, worker_command)
from backend.onprem.runtime.kubeadm import TRAFFIC_IMAGE
from backend.onprem.policy.policy_traffic import receiver_summary
from backend.onprem.scenarios.round_runtime import RoundRuntimeBlocked, action, fresh, native_receiver_pods
from backend.onprem.scenarios.rounds import RoundConflict
from backend.onprem.scenarios.round_workload import applied_rates, plan_for_stage, validate_record_workload
from backend.onprem.runtime.ue import EvidenceVerifier, SLICES, blank_status, seconds


IDENTITY_FIELDS = ("supi", "generation", "ip", "sessionId", "podUid", "interface", "upf",
                   "smContextRef", "pfcpSeid", "dnn", "sst", "sd", "upfEpoch")
LEASE_FIELDS = ("supi", "slice", "generation", "podUid", "ip", "sessionId", "interface", "upf",
                "smContextRef", "pfcpSeid", "dnn", "sst", "sd", "upfEpoch")


def status_error_diagnostic(errors):
    """Persist bounded local reason codes, never arbitrary adapter exception text."""
    known = {
        "Last observation expired": "last_observation_expired",
        "Native bootstrap observation expired": "bootstrap_observation_expired",
        "Runtime reconciliation pending after backend restart": "reconciliation_pending",
        "Runtime or identity evidence adapter is unavailable; no completion inferred": "adapter_unavailable",
        "Evidence belongs to another generation": "foreign_generation",
        "Evidence is stale or predates the generation": "stale_or_predating_evidence",
        "Malformed per-UE evidence": "malformed_per_ue_evidence",
        "Malformed identity evidence": "malformed_identity_evidence",
        "Native UPF evidence unavailable or incompatible": "upf_evidence_unavailable",
        "Native UPF dump is stale": "upf_dump_stale",
        "Native source snapshot exceeded freshness deadline": "source_snapshot_deadline",
        "Native evidence snapshot exceeded freshness deadline": "evidence_snapshot_deadline",
        "Generation or Pod UID changed during observation": "generation_or_uid_changed",
        "Native OAM evidence collection failed or exceeded deadline": "oam_collection_deadline",
        "Native OAM collection cancelled or timed out": "oam_collection_cancelled_or_timeout",
        "Native AMF/SMF OAM request failed": "oam_request_failed",
        "Current RAN identity unavailable": "ran_identity_unavailable",
        "SMF exposes no complete context inventory; zero-session completion cannot be verified": "smf_global_inventory_unavailable",
    }
    for source in ("ue", "amf", "smf", "upf", "probe"):
        known[f"{source} identity evidence is unavailable or stale"] = source + "_identity_unavailable_or_stale"
    phases = {"native_sources", "kubernetes_pods", "native_oam", "subscriber_pool", "gnb_ngap",
              "pod_ownership", "source_join", "ue_tun_probes", "generation_uid_recheck",
              "native_upf_embb", "native_upf_urllc", "native_upf_mmtc", "native_upf_v2x"}
    error_types = {"TimeoutExpired", "TimeoutError", "CalledProcessError", "OSError", "ValueError",
                   "KeyError", "TypeError", "RuntimeError", "JSONDecodeError", "ConnectionError"}
    if type(errors) is not list:
        return {"statusErrorCodes": ["malformed_error_list"], "statusErrorCount": None,
                "statusErrorsTruncated": False}
    codes = []
    for error in errors[:8]:
        code = "unclassified"
        if type(error) is str and len(error) <= 256:
            code = known.get(error, code)
            match = re.fullmatch(r"Native evidence unavailable: phase=([a-z_]+); errorType=([A-Za-z]+)", error)
            if match and match[1] in phases and match[2] in error_types:
                code = "native_evidence_unavailable." + match[1] + "." + match[2]
        codes.append(code)
    return {"statusErrorCodes": codes, "statusErrorCount": len(errors),
            "statusErrorsTruncated": len(errors) > 8}


class NativeBatchSnapshotBlocked(RoundRuntimeBlocked):
    def __init__(self, diagnostic):
        super().__init__("Fresh native batch snapshot required")
        self.code = "batch.native_snapshot_unavailable"
        self.nativeSnapshotDiagnostic = diagnostic


class NativeRoundBatch:
    def __init__(self, resources, ledger, *, enabled=False):
        self.resources, self.ledger, self.enabled = resources, ledger, enabled

    def retired_epoch_command(self, raw, pinned_digest, physical, *, enabled=False, now=None, artifacts=None):
        """Unwired preparation only: never exec, claim, acknowledge or clean here.

        Future caller MUST own maintenance admission and drained coordinator work.
        Normal transport deliberately does not accept this exceptional command.
        """
        from backend.onprem.policy.retired_epoch import validate, require
        from backend.onprem.policy.retired_epoch_worker import command
        current = self.ledger.current()
        require(enabled is True and self._owned(current))
        matches = [a for a in current['actions'] if a.get('maintenance')]
        require(len(matches) == 1)
        record = matches[0]
        jobs = build_jobs(record['bindings'], aggregate_kbps=record['aggregateKbps'],
                          offered_by_supi=record['offeredBySupi'])
        require([asdict(job) for job in jobs] == record['jobs'])
        validate_record_workload(record, current, allow_legacy=True)
        maintenance = record['maintenance']
        reservation = {'state': maintenance.get('state'), 'approvalDigest': maintenance.get('authorizationSha256'),
                       'actionId': record['id'], 'token': record['token'],
                       'approvalId': maintenance.get('approvalId'), 'reservationId': maintenance.get('id'),
                       'planDigest': maintenance.get('planSha256')}
        approval, receipt = validate(raw, pinned_digest, current, physical, reservation,
                                     now=time.time() if now is None else now, enabled=enabled, artifacts=artifacts)
        pod = self._pod(approval['pod'], approval['podUid'], jobs)
        statuses = [c for c in pod['status']['containerStatuses'] if c['name'] == 'traffic']
        require(len(statuses) == 1 and statuses[0].get('containerID') == approval['newContainerId']
                and type(statuses[0].get('restartCount')) is int
                and statuses[0]['restartCount'] == approval['restartCount'])
        # Construction is not authorization to execute after an arbitrary delay.
        # Batch2 must redo fresh runtime/Pod/expiry fences around actual dispatch.
        return command(approval, receipt), receipt

    def _owned(self, snapshot):
        current = self.ledger.batch_control()
        generation = self.resources.current_generation()
        current_fence, expected_fence = self._lease_fence(current), self._lease_fence(snapshot)
        return (current.get("roundId") == snapshot.get("roundId")
                and current.get("generation") == snapshot.get("generation")
                and current_fence is not False and expected_fence is not False
                and current_fence == expected_fence
                and current.get("stage") != "completed" and generation is not None
                and generation.get("generation") == snapshot.get("generation")
                and self.resources.policy_quiet() is True)

    @staticmethod
    def _lease_fence(snapshot):
        lease = snapshot.get("fleetLease")
        if lease is None:
            return None
        if (not isinstance(lease, dict) or type(lease.get("generation")) is not int
                or lease["generation"] != snapshot.get("generation")
                or not isinstance(lease.get("fleetDigest"), str) or not re.fullmatch(r"[0-9a-f]{64}", lease["fleetDigest"])
                or not isinstance(lease.get("supis"), list) or lease["supis"] != sorted(lease["supis"])
                or len(set(lease["supis"])) != len(lease["supis"])
                or not isinstance(lease.get("counts"), dict) or set(lease["counts"]) != set(SLICES)
                or any(type(value) is not int or value < 0 for value in lease["counts"].values())
                or sum(lease["counts"].values()) != len(lease["supis"])
                or not isinstance(lease.get("identities"), list)
                or len(lease["identities"]) != len(lease["supis"])
                or any(not isinstance(row, dict) or set(row) != set(LEASE_FIELDS) for row in lease["identities"])
                or [row["supi"] for row in lease["identities"]] != lease["supis"]
                or {name: sum(row["slice"] == name for row in lease["identities"]) for name in SLICES} != lease["counts"]):
            return False
        return (snapshot.get("roundId"), lease["generation"], lease["fleetDigest"],
                tuple(lease["supis"]), tuple(tuple(row[field] for field in LEASE_FIELDS) for row in lease["identities"]))

    def _selected_rows(self, snapshot, rows):
        fence = self._lease_fence(snapshot)
        if fence is False:
            raise RoundRuntimeBlocked("Batch fleet lease identity is invalid")
        if fence is None:
            selected = rows
        else:
            by_supi = {row.get("supi"): row for row in rows}
            if len(by_supi) != len(rows) or any(supi not in by_supi for supi in fence[3]):
                raise RoundRuntimeBlocked("Leased batch SUPI is missing or duplicated")
            selected = [by_supi[supi] for supi in fence[3]]
            identities = snapshot["fleetLease"]["identities"]
            if any(tuple(row.get(field) for field in LEASE_FIELDS) != tuple(identity[field] for field in LEASE_FIELDS)
                   for row, identity in zip(selected, identities)):
                raise RoundRuntimeBlocked("Leased batch PDU identity changed")
        return selected

    def _jobs_owned(self, jobs, snapshot, *, shard=False):
        if not self._owned(snapshot):
            return False
        expected = set(snapshot.get("fleetLease", {}).get("supis", [])) if snapshot.get("fleetLease") else {
            row.get("supi") for row in snapshot.get("perUe", [])}
        actual = {job.supi for job in jobs}
        return bool(actual) and (actual <= expected if shard else actual == expected)

    def _pod(self, name, uid, jobs):
        pod = self.resources.traffic.pod(name, uid)
        metadata = pod.get("metadata", {})
        labels = metadata.get("labels", {})
        if (metadata.get("namespace") != self.resources.controller.driver.namespace
                or metadata.get("name") != name or metadata.get("uid") != uid
                or metadata.get("deletionTimestamp") or pod.get("status", {}).get("phase") != "Running"
                or not any(c.get("name") == "traffic" and c.get("image") == TRAFFIC_IMAGE
                           for c in pod.get("spec", {}).get("containers", []))
                or not any(c.get("name") == "traffic" and c.get("ready") is True
                           and c.get("state", {}).get("running") is not None
                           for c in pod.get("status", {}).get("containerStatuses", []))):
            raise RoundRuntimeBlocked("Batch Pod UID, readiness, namespace or pinned image changed")
        ue_jobs = [j for j in jobs if (j.ue_pod, j.ue_uid) == (name, uid)]
        receiver_jobs = [j for j in jobs if (j.receiver_pod, j.receiver_uid) == (name, uid)]
        if bool(ue_jobs) == bool(receiver_jobs):
            raise RoundRuntimeBlocked("Batch Pod has no unique recorded role")
        if ue_jobs:
            supis = json.loads(metadata.get("annotations", {}).get("cityverse.io/supis", "[]"))
            if (labels.get("cityverse.io/managed-by") != "onprem-ue-controller"
                    or any(labels.get("cityverse.io/generation") != str(j.generation) or j.supi not in supis for j in ue_jobs)
                    or not any(c.get("name") == "ue" and c.get("image") == self.resources.controller.driver.image
                               for c in pod.get("spec", {}).get("containers", []))):
                raise RoundRuntimeBlocked("Batch UE ownership or pinned image changed")
        elif (labels.get("cityverse.io/runtime") != "kubeadm" or labels.get("cityverse.io/role") != "upf"
              or any(labels.get("app.kubernetes.io/name") != "n6-" + j.upf_name.removeprefix("upf-") for j in receiver_jobs)):
            raise RoundRuntimeBlocked("Batch N6 receiver ownership changed")
        return pod

    def _transport(self, jobs, snapshot, cancelled=lambda: False, *, shard=False):
        def execute(name, uid, argv, timeout):
            if type(timeout) not in (int, float) or not math.isfinite(timeout) or not 0 < timeout <= 38:
                raise RoundRuntimeBlocked("Batch command differs from validated job manifest")
            role = argv[4] if len(argv) > 4 and isinstance(argv[4], str) else "unknown"
            started = time.monotonic()
            deadline = time.monotonic() + timeout
            def blocked(code, message, substage):
                elapsed = time.monotonic() - started
                exc = RoundRuntimeBlocked(message)
                exc.code = code
                exc.transport_diagnostic = {
                    "kind": "transport",
                    "role": role if role in {"server", "client", "ready", "client_ready", "release", "cancel"} else "unknown",
                    "pod": name if isinstance(name, str) else "unknown",
                    "transportSubstage": substage,
                    "elapsedSeconds": elapsed,
                    "budgetSeconds": timeout,
                }
                return exc
            def remaining(substage):
                value = deadline - time.monotonic()
                if value <= 0:
                    raise blocked('batch.transport_deadline_expired', "Batch transport deadline expired", substage)
                return value
            if not self._jobs_owned(jobs, snapshot, shard=shard):
                raise RoundRuntimeBlocked("Batch round ownership changed")
            # BatchTraffic is the sole command builder; still reject accidental
            # command substitution or a token different from the durable intent.
            if (len(argv) != 8 or argv[:2] != ["bash", "-c"] or argv[3] != "cityverse-batch"
                    or argv[4] not in {"server", "client", "ready", "client_ready", "release", "cancel"}):
                raise blocked('batch.transport_command_invalid', "Invalid batch worker command", "command_validate")
            token = argv[5]
            recorded = [a for a in self.ledger.batch_control()["actions"]
                        if a.get("kind") == "traffic_window" and a.get("mode") == "batch" and a.get("token") == token]
            if len(recorded) != 1 or recorded[0].get("jobs") != [asdict(j) for j in jobs]:
                raise RoundRuntimeBlocked("Batch execution lacks its exact durable intent")
            current = self.ledger.batch_control()
            if argv[4] in {"server", "client", "client_ready", "release"} and (
                    current.get("stage") not in {"measuring_baseline", "measuring_result"}
                    or current.get("stage") != recorded[0].get("stage")
                    or current.get("executionOutcome") is not None
                    or recorded[0].get("cleanupVerified") is not False or cancelled()):
                raise RoundRuntimeBlocked("Batch launch reservation is no longer active")
            validate_record_workload(recorded[0], current, allow_legacy=argv[4] in {"ready", "cancel"})
            group = [j for j in jobs if (j.receiver_pod, j.receiver_uid) == (name, uid)] if argv[4] == "server" else [j for j in jobs if (j.ue_pod, j.ue_uid) == (name, uid)]
            if argv[4] in {"ready", "cancel"}:
                group = []
            if (argv != worker_command(argv[4], token, group, epoch=int(argv[6]),
                                       profile=SHARD_PROFILE if shard else LEGACY_PROFILE)
                    or type(timeout) not in (int, float) or not math.isfinite(timeout) or not 0 < timeout <= 38):
                raise RoundRuntimeBlocked("Batch command differs from validated job manifest")
            remaining("before_preflight_read")
            # Existing Pod/native read APIs are not interruptible by this budget.
            # Recheck after every such read: never dispatch late or claim a hard
            # wall-time bound on the read itself. Post-dispatch expiry is unknown.
            self._pod(name, uid, jobs)
            remaining("after_preflight_read")
            if argv[4] in {"server", "client", "client_ready", "release"} and cancelled():
                raise RoundRuntimeBlocked("Batch launch was cancelled during Pod fencing")
            try:
                raw = self.resources.traffic._run(["exec", name, "-c", "traffic", "--", *argv], timeout=remaining("dispatch"))
            except subprocess.TimeoutExpired as exc:
                raise blocked('batch.transport_deadline_expired', "Batch transport deadline expired", "dispatch") from exc
            remaining("after_dispatch")
            self._pod(name, uid, jobs)
            remaining("after_postflight_read")
            if not self._owned(snapshot):
                raise RoundRuntimeBlocked("Batch ownership changed during execution")
            remaining("complete")
            return raw
        return execute

    def _native_guard(self, jobs, snapshot, *, shard=False):
        if not self._jobs_owned(jobs, snapshot, shard=shard):
            return False
        generation = self.resources.current_generation()
        evidence = self.resources.controller.adapter.observe(generation["generation"])
        status = EvidenceVerifier(stable_seconds=0).evaluate(generation, evidence)
        if status.get("status") != "established" or not fresh(status.get("observedAt")):
            return False
        try:
            selected = self._selected_rows(snapshot, status["perUe"])
        except RoundRuntimeBlocked:
            return False
        rows = {r["supi"]: r for r in selected}
        if not ({j.supi for j in jobs} <= set(rows) if shard else set(rows) == {j.supi for j in jobs}):
            return False
        for job in jobs:
            expected = (job.supi, job.generation, job.ue_ip, job.session_id, job.ue_uid, job.tun,
                        job.upf_name, job.sm_context_ref, job.pfcp_seid, job.dnn, job.sst, job.sd, job.upf_epoch)
            if tuple(rows[job.supi].get(k) for k in IDENTITY_FIELDS) != expected:
                return False
        return self._owned(snapshot)

    def _require_snapshot(self, snapshot, status):
        owned = self._owned(snapshot)
        observed = status.get("observedAt")
        now = time.time()
        status_fresh = fresh(observed, now=now)
        status_matches = status.get("status") == "established"
        generation_matches = status.get("generation") == snapshot["generation"]
        if not (owned and generation_matches and status_fresh and status_matches):
            failed = []
            if not owned:
                failed.append("ownership")
            if not generation_matches:
                failed.append("generation")
            if not status_fresh:
                failed.append("freshness")
            if not status_matches:
                failed.append("status")
            try:
                age = now - seconds(observed)
            except (TypeError, ValueError):
                age = None
            raise NativeBatchSnapshotBlocked({
                "failedConjuncts": failed,
                "owned": owned,
                "expectedGeneration": snapshot["generation"],
                "observedGeneration": status.get("generation"),
                "status": status.get("status"),
                "observedAt": observed,
                "observerNow": now,
                "ageSeconds": age,
                "freshnessMaxSeconds": 15,
                **status_error_diagnostic(status.get("errors")),
            })

    def _bindings(self, snapshot):
        # Controller.status() is a polling cache. A valid prior traffic window
        # can outlive that cache; admission must read current native evidence,
        # not promote/re-date the cache or retry the failed traffic window.
        if not self._owned(snapshot):
            raise RoundRuntimeBlocked("Batch round ownership changed before native observation")
        generation = self.resources.current_generation()
        if generation is None or generation.get("generation") != snapshot.get("generation"):
            raise RoundRuntimeBlocked("Batch generation changed before native observation")
        try:
            evidence = deepcopy(self.resources.controller.adapter.observe(generation["generation"]))
        except Exception as exc:
            status = blank_status(generation["generation"], generation["desired"])
            status.update(status="verification_unavailable", errors=[
                "Native evidence unavailable: phase=native_sources; errorType=" + type(exc).__name__])
            self._require_snapshot(snapshot, status)
            raise  # Defensive: unavailable evidence must never be accepted.
        status = EvidenceVerifier(stable_seconds=0).evaluate(generation, evidence)
        self._require_snapshot(snapshot, status)
        pods = self.resources._pods()  # Pod GET only; no pre-intent worker exec.
        # Re-evaluate the same immutable source snapshot after Pod I/O. Its
        # oldest individual source can expire even when observedAt is fresh.
        status = EvidenceVerifier(stable_seconds=0).evaluate(generation, evidence)
        self._require_snapshot(snapshot, status)
        receivers = native_receiver_pods(pods, self.resources.controller.driver.namespace)
        selected = self._selected_rows(snapshot, status.get("perUe", []))
        rows = {r["supi"]: r for r in selected}
        if len(rows) != len(selected) or set(rows) != {r["supi"] for r in snapshot["perUe"]}:
            raise RoundRuntimeBlocked("Batch native population changed")
        bindings = []
        for owner in snapshot["perUe"]:
            row = rows[owner["supi"]]
            if (row.get("trafficVerified") is not True or any(row.get(k) != owner[v] for k, v in
                    (("ip", "ueIp"), ("sessionId", "sessionId"), ("podUid", "podUid"), ("interface", "tun"), ("upf", "upf")))):
                raise RoundRuntimeBlocked("Batch native PDU differs from round identity")
            if any(owner.get(k) is None or row.get(k) != owner[k] for k in
                   ("smContextRef", "pfcpSeid", "dnn", "sst", "sd", "upfEpoch")):
                raise RoundRuntimeBlocked("Batch immutable PDU identity differs from established round")
            ue = [p for p in pods if p.get("metadata", {}).get("uid") == owner["podUid"]]
            if len(ue) != 1:
                raise RoundRuntimeBlocked("Unique batch UE Pod required")
            receiver = receivers[owner["slice"]]["metadata"]
            bindings.append({**{k: row.get(k) for k in IDENTITY_FIELDS if k != "interface"},
                             "slice": owner["slice"], "tun": row["interface"], "pod": ue[0]["metadata"]["name"],
                             "receiverPod": receiver["name"], "receiverUid": receiver["uid"]})
        self._require_snapshot(snapshot, status)
        return bindings

    async def sample(self, snapshot, reserve, *, cancelled=lambda: False):
        if not self.enabled:
            raise RoundRuntimeBlocked("Batch traffic is disabled")
        return await asyncio.to_thread(self._sample, deepcopy(snapshot), reserve, cancelled)

    async def sample_shards(self, snapshot, reserve_shard, *, cancelled=lambda: False):
        """Execute all pre-journaled shard intents concurrently and drain on failure."""
        if not self.enabled:
            raise RoundRuntimeBlocked('Batch traffic is disabled')
        return await asyncio.to_thread(self._sample_shards, deepcopy(snapshot), reserve_shard, cancelled)

    def _sample_shards(self, snapshot, reserve_shard, cancelled):
        bindings = sorted(self._bindings(snapshot), key=lambda row: row['supi'])
        if len(bindings) <= 50:
            raise RoundRuntimeBlocked('Sharded path requires more than 50 UEs')
        workload = plan_for_stage(snapshot)
        rates = applied_rates(workload)
        budget = workload['appliedUplinkKbps']
        shards = build_shards(bindings, round_id=snapshot['roundId'], generation=snapshot['generation'],
                              aggregate_kbps=budget, offered_by_supi=rates)
        intents = []
        for index, jobs in enumerate(shards):
            rows = bindings[index*50:(index+1)*50]
            shard_rates = {row['supi']: rates[row['supi']] for row in rows}
            token = uuid4().hex
            if cancelled() or reserve_shard(token, deepcopy(rows), [asdict(j) for j in jobs],
                                            shard_rates, sum(shard_rates.values()),
                                            workload=deepcopy(workload), shard_index=index,
                                            shard_count=len(shards)) is not True:
                raise RoundRuntimeBlocked('Shard intent reservation failed')
            action_rows = [a for a in self.ledger.current()['actions']
                           if a.get('kind') == 'traffic_window' and a.get('token') == token]
            if len(action_rows) != 1 or action_rows[0].get('jobs') != [asdict(j) for j in jobs]:
                raise RoundRuntimeBlocked('Shard intent was not durably recorded')
            intents.append((token, action_rows[0]['id'], rows, shard_rates))
        def run(index):
            jobs = shards[index]
            token, _, rows, shard_rates = intents[index]
            batch = BatchTraffic(
                execute=self._transport(jobs, snapshot, cancelled, shard=True),
                fence=lambda: self._owned(snapshot),
                native_guard=lambda observed: not cancelled() and observed == jobs
                    and self._native_guard(jobs, snapshot, shard=True),
                diagnostic_reporter=self._diagnostic_reporter(snapshot, jobs),
                failure_reporter=self._failure_reporter(snapshot), cancelled=cancelled)
            return batch.sample(rows, token=token,
                                reserve=lambda actual, observed: actual == token and observed == jobs,
                                aggregate_kbps=sum(shard_rates.values()), offered_by_supi=shard_rates,
                                profile=SHARD_PROFILE, shard_index=index)
        with ThreadPoolExecutor(max_workers=len(shards)) as pool:
            futures = [pool.submit(run, index) for index in range(len(shards))]
            results, errors = [], []
            for future in futures:
                try:
                    results.append(future.result())
                except Exception as exc:
                    results.append(None)
                    errors.append(exc)
        if errors:
            raise errors[0]  # All submitted workers have drained; partial raw is in each action.
        receipts = [dict(roundId=snapshot['roundId'], generation=snapshot['generation'],
                         shardIndex=index, token=intents[index][0], jobs=shards[index],
                         records=results[index]['rawRecords']) for index in range(len(shards))]
        aggregate = aggregate_shards(shards, receipts, round_id=snapshot['roundId'],
                                     generation=snapshot['generation'], now=time.time())
        owners = {row['supi']: row for row in snapshot['perUe']}
        reports = []
        for sample in aggregate['samples']:
            job = sample['job']
            receiver = receiver_summary(sample['server'] if job.direction == 'ul' else sample['client'])
            reports.append({**{key: value for key, value in sample.items() if key != 'job'},
                'binding': {**owners[job.supi], 'ip': job.ue_ip, 'generation': job.generation},
                'direction': job.direction, 'receiverPodUid': job.receiver_uid,
                'endpoint': job.endpoint, 'port': job.port, 'durationSeconds': job.duration,
                'offeredTargetMbps': job.offered_kbps / 1000, 'receivedBytes': receiver['bytes'],
                'source': 'native-iperf3-receiver'})
        return {'shardActionIds': [item[1] for item in intents],
                'shardReceipts': [{'actionId': intents[i][1], 'token': intents[i][0],
                                   'shardIndex': i, 'cleanupVerified': results[i]['cleanupVerified']}
                                  for i in range(len(shards))],
                'aggregate': {key: aggregate[key] for key in
                              ('effectiveStartedAt', 'effectiveFinishedAt', 'flowCount', 'source')},
                'reports': reports, 'jobs': [asdict(job) for shard in shards for job in shard],
                'workload': workload, 'cleanupVerified': True}

    def _diagnostic_reporter(self, snapshot, jobs):
        """Persist bounded unvalidated worker receipts, never promote evidence."""
        expected = {j.key: j for j in jobs}
        phases = {"native_preflight", "receiver_prepare", "client_measurement", "native_postflight",
                  "evidence_reduce", "cleanup", "final_freshness"}
        timing = {"observerNow"} | {name + suffix for name in
                  ("startedAt", "finishedAt", "receiverStartedAt", "receiverFinishedAt") for suffix in ("Min", "Max")}
        fields = {"job", "client", "server", "clientExit", "serverExit", "startedAt", "finishedAt",
                  "receiverStartedAt", "receiverFinishedAt"}
        raw_cache, raw_sha = None, None
        manifest = [asdict(j) for j in jobs]
        def persist(token, phase, records, diagnostics):
            nonlocal raw_cache, raw_sha
            from backend.onprem.scenarios.batch_traffic import validate_batch_spans
            if (phase not in phases or not isinstance(records, dict) or len(records) > 100
                    or set(records) - expected.keys() or set(diagnostics) not in (timing,timing|{'phaseSpans'})
                    or any(v is not None and (type(v) not in (int, float) or not math.isfinite(v))
                           for k,v in diagnostics.items() if k!='phaseSpans')
                    or ('phaseSpans' in diagnostics and not validate_batch_spans(diagnostics['phaseSpans']))):
                return False
            raw = {}
            for key, row in records.items():
                if not isinstance(row, dict) or set(row) - fields or row.get("job") != expected[key]:
                    return False
                item = {k: v for k, v in row.items() if k != "job"}
                if raw_cache is not None:
                    raw[key] = item
                    continue
                for name, value in item.items():
                    if name in {"client", "server"}:
                        if not isinstance(value, dict) or len(json.dumps(value, allow_nan=False).encode()) > 128 * 1024:
                            return False
                    elif name.endswith("Exit"):
                        if type(value) is not int or not -128 <= value <= 255:
                            return False
                    elif value is not None and (type(value) not in (int, float) or not math.isfinite(value)):
                        return False
                raw[key] = item
            from backend.onprem.evidence.batch_receipts import same_json
            if raw_cache is not None and not same_json(raw_cache, raw):
                return False  # Even nested bool/int substitutions are changes.
            if raw_cache is None and len(json.dumps(raw, allow_nan=False).encode()) > 8 * 1024 * 1024:
                return False
            try:
                receipt = self.ledger.batch_checkpoint(snapshot['roundId'], snapshot['generation'], token,
                    manifest, phase, diagnostics, raw=raw if raw_cache is None else None, raw_sha=raw_sha)
            except (RoundConflict, ValueError):
                return False
            if raw_cache is None:
                raw_cache, raw_sha = deepcopy(raw), receipt['rawSha256']
            return True
        return persist

    def _failure_reporter(self, snapshot):
        def persist(token, phase, code, exits):
            phases = {"native_preflight", "receiver_prepare", "client_measurement", "native_postflight",
                      "evidence_reduce", "cleanup", "final_freshness"}
            if phase not in phases or code not in BATCH_ERROR_CODES or not isinstance(exits, list) or len(exits) > 100:
                return False
            for _ in range(3):
                current = self.ledger.current()
                if any(current.get(k) != snapshot.get(k) for k in ("roundId", "generation")):
                    return False
                records = [a for a in current["actions"] if a.get("kind") == "traffic_window" and a.get("token") == token]
                if len(records) != 1:
                    return False
                record = records[0]
                keys = {j["key"] for j in record["jobs"]}
                for row in exits:
                    if not isinstance(row, dict):
                        return False
                    if row.get("kind") == "transport":
                        if (set(row) != {"kind", "role", "pod", "transportSubstage", "elapsedSeconds", "budgetSeconds"}
                                or row.get("role") not in {"server", "client", "ready", "client_ready", "release", "cancel", "unknown"}
                                or not isinstance(row.get("pod"), str) or len(row["pod"]) > 253
                                or row.get("transportSubstage") not in {"command_validate", "before_preflight_read",
                                                                        "after_preflight_read", "dispatch", "after_dispatch",
                                                                        "after_postflight_read", "complete"}
                                or any(type(row.get(k)) not in (int, float) or not math.isfinite(row[k]) or row[k] < 0
                                       for k in ("elapsedSeconds", "budgetSeconds"))
                                or row["budgetSeconds"] > 38):
                            return False
                    elif row.get("kind") == "worker_result":
                        if (set(row) != {"kind", "role", "pod", "podUid", "jobKeys", "substage",
                                         "errorCategory", "elapsedSeconds", "budgetSeconds"}
                                or row.get("role") not in {"client", "server"}
                                or row.get("substage") not in {"wait", "parse"}
                                or row.get("errorCategory") not in {"timeout", "blocked", "invalid_value", "other"}
                                or not isinstance(row.get("jobKeys"), list)
                                or any(not isinstance(k, str) for k in row["jobKeys"])
                                or any(type(row.get(k)) not in (int, float) or not math.isfinite(row[k]) or row[k] < 0
                                       for k in ("elapsedSeconds", "budgetSeconds"))
                                or row["budgetSeconds"] > 38):
                            return False
                        prefix = "ue" if row["role"] == "client" else "receiver"
                        expected = sorted(j["key"] for j in record["jobs"]
                                          if j.get(prefix + "_pod") == row.get("pod")
                                          and j.get(prefix + "_uid") == row.get("podUid"))
                        if not expected or row["jobKeys"] != expected:
                            return False
                    elif (set(row) - {"key", "clientExit", "serverExit"}
                          or row.get("key") not in keys
                          or any(type(v) is not int or not -128 <= v <= 255 for k, v in row.items() if k != "key")):
                        return False
                if any(a.get("kind") == "traffic_failure" and a.get("trafficActionId") == record["id"]
                       and a.get("phase") == phase and a.get("code") == code for a in current["actions"]):
                    return True
                receipt = action("traffic_failure", trafficActionId=record["id"], phase=phase,
                                 code=code, workerExits=deepcopy(exits))
                try:
                    self.ledger.update(current["roundId"], current["sequence"], {"actions": [*current["actions"], receipt]})
                    return True
                except RoundConflict:
                    continue
            return False
        return persist

    def _sample(self, snapshot, reserve, cancelled):
        bindings = sorted(self._bindings(snapshot), key=lambda row: row["supi"])
        # Requested and applied loads are distinct, explicit and frozen before
        # any remote operation. No caller-selected profile or hidden scaling.
        workload = plan_for_stage(snapshot)
        rates = applied_rates(workload)
        budget = workload["appliedUplinkKbps"]
        jobs = build_jobs(bindings, aggregate_kbps=budget, offered_by_supi=rates)
        token = uuid4().hex
        def persist(actual_token, actual_jobs):
            if actual_token != token or actual_jobs != jobs:
                raise RoundRuntimeBlocked("Batch intent changed during reservation")
            return reserve(token, deepcopy(bindings), [asdict(j) for j in jobs], rates, budget,
                           workload=deepcopy(workload))
        batch = BatchTraffic(execute=self._transport(jobs, snapshot, cancelled), fence=lambda: self._owned(snapshot),
                             native_guard=lambda observed: not cancelled() and observed == jobs and self._native_guard(jobs, snapshot),
                             diagnostic_reporter=self._diagnostic_reporter(snapshot, jobs),
                             failure_reporter=self._failure_reporter(snapshot), cancelled=cancelled)
        result = batch.sample(bindings, token=token, reserve=persist, aggregate_kbps=budget, offered_by_supi=rates)
        samples = reduce_evidence(jobs, result["rawRecords"], now=time.time())
        owners = {r["supi"]: r for r in snapshot["perUe"]}
        reports = []
        for sample in samples:
            job = sample["job"]
            receiver = receiver_summary(sample["server"] if job.direction == "ul" else sample["client"])
            reports.append({**{k: v for k, v in sample.items() if k != "job"},
                "binding": {**owners[job.supi], "ip": job.ue_ip, "generation": job.generation},
                "direction": job.direction, "receiverPodUid": job.receiver_uid,
                "endpoint": job.endpoint, "port": job.port, "durationSeconds": job.duration,
                "offeredTargetMbps": job.offered_kbps / 1000, "receivedBytes": receiver["bytes"],
                "source": "native-iperf3-receiver"})
        return {"token": token, "reports": reports, "jobs": [asdict(j) for j in jobs],
                "workload": workload, "cleanupVerified": result["cleanupVerified"]}

    async def cleanup(self, snapshot):
        return await asyncio.to_thread(self._cleanup, deepcopy(snapshot))

    def _cleanup(self, snapshot):
        for record in snapshot.get("actions", []):
            if record.get("kind") != "traffic_window" or record.get("mode") != "batch" or record.get("cleanupVerified") is True:
                continue
            validate_record_workload(record, snapshot, allow_legacy=True)
            shard = record.get('shardIndex') is not None
            jobs = build_jobs(record["bindings"], aggregate_kbps=record["aggregateKbps"],
                              offered_by_supi=record["offeredBySupi"],
                              profile=SHARD_PROFILE if shard else LEGACY_PROFILE,
                              shard_index=record['shardIndex'] if shard else 0)
            if [asdict(j) for j in jobs] != record.get("jobs"):
                raise RoundRuntimeBlocked("Durable batch job identities are inconsistent")
            batch = BatchTraffic(execute=self._transport(jobs, snapshot, shard=shard),
                                 fence=lambda: self._owned(snapshot), native_guard=lambda _: False)
            batch.recover(record["bindings"], token=record["token"],
                          profile=SHARD_PROFILE if shard else LEGACY_PROFILE)
            # Persist recovery before a normal UE stop removes these exact Pods.
            current = self.ledger.current()
            actions = deepcopy(current["actions"])
            matches = [a for a in actions if a.get("id") == record["id"] and a.get("token") == record["token"]]
            if len(matches) != 1:
                raise RoundRuntimeBlocked("Batch cleanup ownership changed")
            matches[0]["cleanupVerified"] = True
            self.ledger.update(current["roundId"], current["sequence"], {"actions": actions})
        return True
