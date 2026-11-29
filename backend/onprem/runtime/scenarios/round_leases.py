"""Manage the leases and owned drain of native round resources."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict
from backend.onprem.core.time_codec import (
    FUTURE_SKEW_SECONDS,
    FreshnessWindow,
    age_fresh,
    seconds,
)
import asyncio
import hashlib
import json
import time
from backend.onprem.domain.evidence.sessions import IDENTITY_FIELDS, V2, session_rows
from backend.onprem.domain.evidence.measurements import fresh, resident_stable_window
from backend.onprem.core.errors import EvidenceUnavailable, ReleaseProofBlocked, RoundRuntimeBlocked
from backend.onprem.domain.evidence.ue import RequestGuardDiagnostic
from backend.onprem.domain.scenarios.demand import slice_counts
from backend.onprem.core.settings import SLICES
from copy import deepcopy


class _RoundLeasesMixin:
    async def request(self, counts,*,reservation=None,spatial_request=None):
        if spatial_request is not None:
            resolved = await asyncio.to_thread(self.prepare_spatial, spatial_request)
            owner = self.round_reader() if callable(self.round_reader) else None
            frozen = (owner or {}).get('spatialDemand', {})
            if frozen and frozen.get('resolution', {}).get('spatialRevision') != resolved['spatialRevision']:
                raise EvidenceConflict('Commissioned RAN registry changed after round admission')
        if reservation is not None:
            # The allocating caller must recheck the same complete contract as
            # admission. Spatial transport alone omits QoS/SLA requirements.
            owner=self.round_reader() if callable(self.round_reader) else None
            if getattr(reservation,'launch_profile_id','').startswith('current-free-ran-'):
                if (not isinstance(owner,dict) or not owner.get('roundId') or owner.get('stage')!='allocating'
                        or owner.get('cancelRequested') is True or owner.get('requestId')!=reservation.request_id
                        or not isinstance(owner.get('allocation'),dict)):
                    raise RoundRuntimeBlocked('Held allocation requires its exact active round workload')
                try:
                    same=(slice_counts(owner['allocation'])==dict(reservation.counts)==dict(counts))
                except (KeyError,TypeError,ValueError):
                    same=False
                if not same:
                    raise RoundRuntimeBlocked('Held allocation requires its exact active round workload')
            workload=deepcopy((owner or {}).get('allocation') or spatial_request or {})
            if owner:
                for name in ('trafficMode','serviceRequirements'):
                    if name in owner:workload[name]=deepcopy(owner[name])
            self.validate_held_workload(reservation,workload)
            # The same owner-checked held allocation becomes the runnable native
            # generation atomically; never fall through to ordinary allocation.
            return await self.controller.request(counts,reservation=reservation,**({"spatial_request":spatial_request} if spatial_request is not None else {}))
        expired = getattr(self.controller, 'expired_stopped_generation', None)
        current = expired(counts) if callable(expired) else None
        if current is None:
            return await self.controller.request(counts,**({"spatial_request":spatial_request} if spatial_request is not None else {}))
        expected = current['generation']
        owner = self.round_reader() if callable(self.round_reader) else None
        fence_keys = ('roundId', 'requestId', 'generation', 'stage')
        owner_fence = {key: owner.get(key) for key in fence_keys} if owner else None

        def admission_guard():
            if callable(self.request_cancel_check):
                self.request_cancel_check()
            if owner_fence is not None:
                latest = self.round_reader()
                if (owner_fence.get('stage') != 'allocating'
                        or latest.get('cancelRequested') is True
                        or {key: latest.get(key) for key in fence_keys} != owner_fence):
                    raise RoundRuntimeBlocked('Round ownership changed during UE allocation')

        diagnostic = self.controller.request_guard_diagnostic(current, self.controller.status())
        started = time.monotonic()
        deadline = started + 120
        diagnostic.update(refreshAttempts=0, refreshOutcome='native_error')

        def same_empty_generation():
            latest = self.controller.store.current()
            return (latest is not None and latest.get('generation') == expected
                and latest.get('created') == current.get('created')
                and latest.get('desired') == dict.fromkeys(SLICES, 0) and latest.get('allocation') == []
                and not any(key in latest['result'] for key in ('recoveryMode', 'hostStateLoss', 'exceptionalRecovery')))

        def reject(outcome):
            diagnostic['refreshOutcome'] = outcome
            message = ('UE allocation generation changed during native refresh' if outcome == 'generation_changed'
                else 'Current UE generation requires operator reconciliation before resize or retirement')
            raise EvidenceUnavailable(message)

        try:
            while True:
                admission_guard()
                if not same_empty_generation():
                    reject('generation_changed')
                if time.monotonic() >= deadline:
                    reject('deadline_exhausted')
                status = self.controller.status()
                try:
                    observed_fresh = age_fresh(time.time() - seconds(status.get('observedAt')),
                        FreshnessWindow(self.controller.verifier.max_age, FUTURE_SKEW_SECONDS))
                except (ValueError, TypeError, OverflowError):
                    observed_fresh = False
                if (status.get('generation') == expected and observed_fresh
                        and status.get('status') == 'stopped' and status.get('errors') == []):
                    diagnostic['refreshOutcome'] = 'refreshed'
                    break
                background_fresh = (observed_fresh and status.get('generation') == expected
                    and status.get('status') == 'verifying_traffic' and not status.get('errors'))
                if (not diagnostic['refreshAttempts'] and not background_fresh
                        and not self.controller._lock.locked()):
                    diagnostic['refreshAttempts'] = 1
                    active = asyncio.create_task(self.controller.reconcile())
                    try:
                        await asyncio.shield(active)
                    except asyncio.CancelledError as cancelled:
                        # A cancelled await cannot stop native to_thread work.
                        # Drain it before allowing the controller/request to move on.
                        while not active.done():
                            try:
                                await asyncio.shield(active)
                            except asyncio.CancelledError:
                                continue
                            except Exception:
                                break
                        if active.done() and not active.cancelled():
                            try:
                                active.result()
                            except Exception:
                                pass
                        raise cancelled
                    if not same_empty_generation():
                        reject('generation_changed')
                    if time.monotonic() >= deadline:
                        reject('deadline_exhausted')
                    status = self.controller.status()
                    if status.get('errors') or status.get('status') not in {'stopped', 'verifying_traffic'}:
                        reject('not_ready')
                    continue
                if status.get('errors') and status.get('errors') != ['Last observation expired']:
                    reject('not_ready')
                # Only read status here. The existing controller.run supplies
                # native captures and retains the original 15s/60s stability rules.
                await asyncio.sleep(min(max(.001, self.controller.poll_seconds),
                    max(0., deadline - time.monotonic())))
            admission_guard()
            result = await self.controller.request(counts, expected_generation=expected, admission_guard=admission_guard,**({"spatial_request":spatial_request} if spatial_request is not None else {}))
        except BaseException as exc:
            if (isinstance(exc, asyncio.CancelledError)
                    or type(exc) is RoundRuntimeBlocked and str(exc) == 'Round cancelled'):
                diagnostic['refreshOutcome'] = 'cancelled'
            elif isinstance(exc, EvidenceUnavailable) and str(exc) == 'UE allocation generation changed during native refresh':
                diagnostic['refreshOutcome'] = 'generation_changed'
            elif diagnostic.get('refreshOutcome') == 'refreshed':
                diagnostic['refreshOutcome'] = 'not_ready'
            diagnostic['refreshDurationMs'] = (time.monotonic() - started) * 1000
            # Keep the original source code/age that caused this refresh.
            exc.nativeRequestDiagnostic = RequestGuardDiagnostic.normalize(diagnostic)
            raise
        diagnostic['refreshDurationMs'] = (time.monotonic() - started) * 1000
        return {**result, 'nativeRequestDiagnostic': RequestGuardDiagnostic.normalize(diagnostic)}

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
        """Retired dispatch API; historical release diagnostics use a separate reader."""
        raise RoundRuntimeBlocked('startup_executor_not_configured')

    def _historical_fleet_diagnostic(self, counts):
        """Read-only full-fleet identity for historical release; grants no lease."""
        current = self.controller.store.current()
        if not current or not any(current.get("desired", {}).values()):
            return None
        if counts != current.get("desired") and not self.subset_leasing_enabled:
            raise RoundRuntimeBlocked("Subset fleet leasing is capability-gated until every traffic and policy guard is lease-aware")
        if any(current["desired"].get(name, 0) < counts.get(name, 0) for name in SLICES):
            raise RoundRuntimeBlocked("Existing UE fleet has insufficient capacity in a requested slice")
        status = self.status()
        if status.get('schemaVersion') == V2 or any(item.get('device') for item in current.get('allocation', [])):
            raise RoundRuntimeBlocked('v2 resident fleet reuse is not commissioned')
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
        if status.get('schemaVersion') == V2:
            raise RoundRuntimeBlocked('v2 resident fleet reuse is not commissioned')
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
        if snapshot.get('schemaVersion') == V2:
            raise ReleaseProofBlocked('release.v2_resident_reuse_not_commissioned')
        if not await self.prepare_cleanup(snapshot):
            raise ReleaseProofBlocked("release.round_resources_remain")
        current = self.controller.store.current()
        status = self.status()
        lease = snapshot.get("fleetLease")
        zero_workload = snapshot.get("allocation", {}).get("total") == 0
        if zero_workload and not lease:
            if current and sum(current.get("desired", {}).values()):
                resident = self._historical_fleet_diagnostic(current["desired"])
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
        status = self.controller.status()
        snapshot = self.round_reader() if callable(self.round_reader) else None
        if (snapshot and snapshot.get('fixedPopulation') and snapshot.get('generation') is not None
                and snapshot.get('stage') != 'completed' and hasattr(self, 'resident_native')):
            return self.resident_native.project(snapshot['fixedPopulation'], status)
        return status

    def current_generation(self):
        return self.controller.store.current()

    @staticmethod
    def _round_fence(snapshot):
        if snapshot.get('schemaVersion') == 'cityverse.city-scenario-runtime/v1':
            return {key: snapshot.get(key) for key in
                    ('schemaVersion', 'roundId', 'generation', 'requestId', 'cityScenarioDefinitionDigest')}
        if snapshot.get('schemaVersion') == V2:
            identities = sorted(({key: row.get(key) for key in IDENTITY_FIELDS}
                                 for row in session_rows(snapshot)), key=lambda r: r['sessionKey'])
            return {'roundId': snapshot.get('roundId'), 'generation': snapshot.get('generation'),
                    'schemaVersion': V2, 'fleetDigest': None,
                    'populationRevision': snapshot.get('populationRevision', 0),
                    'sessionKeys': [r['sessionKey'] for r in identities], 'identities': identities}
        identities = [{key: row.get(key) for key in ("supi", "slice", "podUid", "sessionId", "ueIp", "tun", "upf")}
                      for row in snapshot.get("perUe", [])]
        return {"roundId": snapshot.get("roundId"), "generation": snapshot.get("generation"),
                "fleetDigest": (snapshot.get("fleetLease") or {}).get("fleetDigest"),
                "supis": sorted(row["supi"] for row in identities), "identities": identities}

    def _owns_round_fence(self, fence, *, diagnostic=None):
        if not callable(self.round_reader) or not isinstance(fence, dict):
            return False
        return self._round_fence_matches(self.round_reader(), fence,diagnostic=diagnostic)

    def _round_fence_matches(self, current, fence, *, diagnostic=None):
        """Match one supplied full read; this helper does not grant freshness."""
        # Keep the original predicate order and short circuit: an unexecuted
        # comparison is absent, rather than a fabricated failed check.
        for name,compare in (
            ('roundIdMatches',lambda:current.get('roundId')==fence.get('roundId')),
            ('generationMatches',lambda:current.get('generation')==fence.get('generation')),
            ('stagePermitsTraffic',lambda:current.get('stage') not in {'cleaning','completed'}),
            ('fleetLeaseMatches',lambda:(current.get('fleetLease') or {}).get('fleetDigest')==fence.get('fleetDigest'))):
            matched=compare()
            if diagnostic is not None:diagnostic[name]=matched
            if not matched:return False
        try:
            actual=self._round_fence(current)
            if diagnostic is not None:
                diagnostic.update(populationRevisionMatches=actual.get('populationRevision')==fence.get('populationRevision'),
                    sessionSetMatches=actual.get('sessionKeys',actual.get('supis'))==fence.get('sessionKeys',fence.get('supis')),
                    fenceIdentityMatches=actual.get('identities')==fence.get('identities'))
            return actual == fence
        except (ValueError, TypeError, KeyError):
            return False

    def _guard(self, binding, fence=None):
        return self._guard_reason(binding, fence) == 'verified'

from backend.onprem.core.errors import EvidenceIntegrityFault
from backend.onprem.core.time_codec import timestamp


class _OwnedRoundDrainMixin:
    def _pods(self):
        reader = getattr(self.controller.driver, 'read_pods', None)
        return (reader() if callable(reader) else
                self.controller.driver.kubectl("get", "pods", "-o", "json"))["items"]

    def _traffic_absent(self, pods):
        from backend.onprem.runtime.scenarios.absence_evidence import require_run_absence
        reader = getattr(self, 'run_traffic_absence_reader', None)
        round_reader = getattr(self, 'round_reader', None)
        snapshot = round_reader() if callable(round_reader) else None
        if not callable(reader) or not isinstance(snapshot, dict):
            raise RoundRuntimeBlocked('Run-owned traffic absence census is not commissioned')
        expected = deepcopy(snapshot)
        request = deepcopy(expected)
        proof = reader(request)
        if request != expected:
            raise RoundRuntimeBlocked('Run-owned traffic census changed its authority context')
        if round_reader() != expected:
            raise RoundRuntimeBlocked('Run-owned traffic authority changed during census')
        return require_run_absence(proof, expected, pods, self.controller.driver.namespace)

    def _ran_context_proof(self):
        observe = getattr(self.controller.driver, "observe_gnb_contexts", None)
        if not callable(observe):
            raise ReleaseProofBlocked("release.ran_context_unavailable")
        profile=getattr(self.controller.driver,'device_profile',None)
        if profile is not None and profile.driver == 'ueransim':
            from backend.onprem.runtime.sources.ueransim import NativeDeviceRanReader, verified_isolated_contexts
            reader=getattr(self.controller.driver,'device_ran_reader',None)
            if not isinstance(reader,NativeDeviceRanReader) or reader.driver is not self.controller.driver:
                raise ReleaseProofBlocked('release.ran_context_unavailable')
            try:
                proof=observe()
                verified=verified_isolated_contexts(proof,profile,reader.groups)
            except (EvidenceUnavailable,ValueError,KeyError,TypeError):
                raise ReleaseProofBlocked('release.ran_context_unavailable') from None
            if verified['ueCount']!=0:
                raise ReleaseProofBlocked('release.ran_contexts_remain')
            return {'metadata':{'source':proof['source'],'scope':proof['scope'],
                        'observedAt':timestamp(min(verified['observed'])),
                        'uniqueGnBCount':verified['uniqueGnBCount'],'ueCount':verified['ueCount'],
                        'sharedGnBs':verified['sharedGnBs'],'readouts':deepcopy(proof['readouts'])},
                    'observed':verified['observed']}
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
        from backend.onprem.runtime.scenarios.engine import run_blocking
        return await run_blocking(self._release_proof, snapshot)

    async def _baseline_cleanup(self):
        from backend.onprem.domain.scenarios.demand import BaselineObservationPending
        try:
            return await self.prepare_cleanup({'actions': []})
        except ReleaseProofBlocked as error:
            if type(error) is ReleaseProofBlocked and error.code == 'cleanup.observation_pending':
                raise BaselineObservationPending() from error
            raise

    async def baseline(self):
        control = self.control_reader() if callable(self.control_reader) else None
        if control and control.get("roundId") and control.get("stage") != "completed":
            raise RoundRuntimeBlocked("Previous round still owns native resources")
        current = self.controller.store.current()
        if current and any(current.get("desired", {}).values()):
            raise RoundRuntimeBlocked('Existing UE fleet requires the fixed-resident scenario path')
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
        from backend.onprem.domain.scenarios.demand import BaselineObservationPending
        try:
            proof = await self.release_proof()
        except TimeoutError as error:
            raise BaselineObservationPending() from error
        return all(proof.get(k) is True for k in ("trafficStopped", "policiesAbsent", "rulesRestored", "uesReleased", "podsAbsent"))

    async def resident_baseline(self):
        """Registration-only residents require a commissioned startup adapter."""
        raise RoundRuntimeBlocked("startup_executor_not_configured")

    async def prepare_cleanup(self, snapshot):
        """Whole-generation scenario cleanup is retired."""
        raise RoundRuntimeBlocked('scenario.legacy_cleanup_retired')

    async def resident_release_evidence(self, snapshot):
        """Issue a short-lived lease-only proof, independent of fleet health.

        Entry is the original cleaning round. Unknown jobs/policies remain
        quarantined. Only exact stopped claims plus fresh, UID-fenced native
        process absence can advance to release; timeouts never synthesize proof.
        """
        if (snapshot.get('stage') != 'cleaning' or not snapshot.get('fixedPopulation')
                or not await self.prepare_cleanup(snapshot)):
            raise ReleaseProofBlocked('release.owned_absence_unverified')
        return await self.readback_city_resident_release_evidence(snapshot)

    async def readback_city_resident_release_evidence(self, snapshot):
        """Re-read absence without launching cleanup, stopping jobs, or changing leases."""
        from pathlib import Path
        from datetime import datetime, timedelta, timezone
        from backend.onprem.domain.evidence.ue import observed_release_evidence
        if snapshot.get('stage') != 'cleaning' or not snapshot.get('fixedPopulation'):
            raise ReleaseProofBlocked('release.owned_absence_unverified')
        if snapshot.get('allocationMode') == 'continuous':
            current_round = self.round_reader() if callable(self.round_reader) else None
            if (not isinstance(current_round, dict) or any(current_round.get(key) != snapshot.get(key)
                    for key in ('roundId','requestId','allocationId','demandId','generation','sequence'))
                    or current_round.get('stage') != 'cleaning'):
                raise ReleaseProofBlocked('release.owned_absence_unverified')
            await self.traffic_execution.readback_city_demand(snapshot['roundId'], snapshot['demandId'],
                deadline_at=datetime.now(timezone.utc)+timedelta(seconds=15))
        directory = getattr(self.traffic_execution, 'continuous_directory', None)
        claims = []
        if directory is not None:
            from backend.onprem.runtime.traffic.continuous_job_control import ContinuousClaim
            for path in Path(directory).glob('*.json'):
                claim = ContinuousClaim.resume(path).data
                fence = claim.get('identity', {}).get('round_fence', {})
                if fence.get('roundId') == snapshot['roundId']:
                    if fence.get('generation') != snapshot['generation'] or claim.get('state') != 'stopped':
                        raise ReleaseProofBlocked('release.owned_job_unknown')
                    claims.append(claim)
        windows = [a for a in snapshot.get('actions', ()) if a.get('kind') == 'traffic_window' and a.get('jobs')]
        if directory is not None and windows:
            from backend.onprem.runtime.scenarios.transition import claim_matches
            latest_jobs = windows[-1]['jobs']
            # Producer seals a compact cohort fence; compare its canonical
            # identity plus every actual job field, not the full journal fence.
            if any(not any(isinstance(c.get('job'), dict) and claim_matches(c['job'], job)
                           for c in claims) for job in latest_jobs):
                raise ReleaseProofBlocked('release.owned_job_unknown')
        started = time.time()
        current = self.controller.store.current()
        pods = await asyncio.to_thread(self._pods)
        if not await asyncio.to_thread(self._traffic_absent, pods):
            raise ReleaseProofBlocked('release.owned_absence_unverified')
        epochs = []
        receiver_uids = {self.service_route(snapshot, row)['application_pod_uid']
                         for row in session_rows(snapshot)}
        for pod in pods:
            if (pod.get('metadata', {}).get('labels', {}).get('cityverse.io/managed-by') != 'onprem-ue-controller'
                    and pod.get('metadata', {}).get('uid') not in receiver_uids):
                continue
            for container in pod.get('status', {}).get('containerStatuses', ()):
                if container.get('name') == 'traffic':
                    epochs.append((pod['metadata']['uid'], container.get('containerID'), container.get('restartCount')))
        if not current or not epochs or time.time()-started > 15 or self.policy_quiet() is not True:
            raise ReleaseProofBlocked('release.owned_absence_unverified')
        if snapshot.get('allocationMode') == 'continuous':
            closing = self.round_reader()
            if (any(closing.get(key) != snapshot.get(key) for key in
                    ('roundId','requestId','allocationId','demandId','generation','sequence','fixedPopulation'))
                    or closing.get('stage') != 'cleaning'
                    or self.city_native_dispatch_authority.outstanding_city_native_dispatch(snapshot['roundId'])):
                raise ReleaseProofBlocked('release.owned_absence_unverified')
        return observed_release_evidence(snapshot, current, started, sorted(epochs))

    def _absent_owned_allocation(self, snapshot):
        """Complete present absence only; never a claim about prior execution."""
        from backend.onprem.runtime.policy.absence import pre_established_device_actions
        current = self.controller.store.current()
        expected = snapshot.get('generation')
        if (not current or current['generation'] != expected or not current['allocation']
                or not any(current['desired'].values()) or current['result'].get('status') != 'failed'
                or snapshot.get('strategy') != 'none' or snapshot.get('fleetLease')
                or snapshot.get('connectivityEvidence') is not None or snapshot.get('perUe') != []
                or snapshot.get('stage') != 'cleaning'
                or not pre_established_device_actions(snapshot)):
            return False
        from backend.onprem.domain.city.population import shards
        names = {f"cv-ue-g{expected}-{unit.get('podIndex', index)}"
                 for index, unit in enumerate(shards(current['allocation'], self.controller.driver.batch_size))}
        raw = self.controller.driver.read_pods()
        if (not isinstance(raw, dict) or not isinstance(raw.get('items'), list)
                or raw.get('metadata', {}).get('continue') or len(raw['items']) > 4096):
            raise RoundRuntimeBlocked('Complete current Pod inventory required for absent allocation recovery')
        seen = set()
        for pod in raw['items']:
            meta = pod.get('metadata', {})
            if (not meta.get('uid') or not meta.get('name') or meta.get('namespace') != self.controller.driver.namespace
                    or meta['name'] in seen):
                raise RoundRuntimeBlocked('Absent allocation inventory identity is incomplete')
            seen.add(meta['name'])
            if (meta['name'] in names
                    or meta.get('labels', {}).get('cityverse.io/managed-by') == 'onprem-ue-controller'):
                return False
        return True

    async def request_owned_drain(self,snapshot,lease,permit,*,admission_guard,recovery=False):
        """Normal stop, or the sole writer's exact owner-safe native-zero path."""
        from backend.onprem.domain.scenarios.readiness import (
            ServiceIntentTrafficLease,
            IntentTrafficDrainPermit,
        )
        if type(lease) is not ServiceIntentTrafficLease or type(permit) is not IntentTrafficDrainPermit:
            raise RoundRuntimeBlocked('Typed formal native drain authority required')
        permit.validate(lease,time.time())
        expected=snapshot.get('generation')
        allocation=self.controller.store.read_generation(expected)
        if allocation is None or allocation['generation']!=expected or snapshot.get('fleetLease'):
            raise RoundRuntimeBlocked('Owned native drain allocation is unavailable')
        admission_guard()
        if self.owned_native_teardown_factory is not None:
            compensated = await self.controller.prepare_unestablished_compensation(self, snapshot,
                execute=(lease, permit, admission_guard))
            if compensated is not None:
                return compensated
            if await asyncio.to_thread(self._absent_owned_allocation, snapshot):
                # Existing typed native-zero CAS recovery, not a fabricated
                # pre-NAS baseline or never-started cancellation receipt.
                return await self.controller.request_owned_drain(lease, permit,
                    expected_generation=expected, original_allocation=deepcopy(allocation['allocation']),
                    owned_snapshot=deepcopy(snapshot), admission_guard=admission_guard,
                    require_absent=True, absence_guard=lambda: self._absent_owned_allocation(snapshot),
                    policy_guard=self.policy_quiet)
            cancelled = await self.controller.prepare_unstarted_cancel(self, snapshot,
                execute=(lease, permit, admission_guard))
            if cancelled is not None:
                return cancelled
            # Accepted-V2 is checked by the adapter before any zero/NAS write.
            # An uncertain previous stop is read back, never dispatched again.
            return await self.controller.request_owned_native_stop(snapshot,lease,permit,
                admission_guard=admission_guard,factory=self.owned_native_teardown_factory)
        if not recovery:
            try:
                return await self.controller.request(dict.fromkeys(SLICES,0),expected_generation=expected,
                    admission_guard=admission_guard)
            except EvidenceUnavailable:
                # This is not a retry of an uncertain native write. The private
                # controller independently requires exact native absence and
                # original-generation CAS before journalling a zero request.
                pass
        return await self.controller.request_owned_drain(lease,permit,expected_generation=expected,
            original_allocation=deepcopy(allocation['allocation']),owned_snapshot=deepcopy(snapshot),
            admission_guard=admission_guard)

    async def request_owned_round_stop(self, snapshot):
        """Stop an exact ordinary spatial allocation, including pre-write retry.

        GenerationStore commits a zero generation before the native driver can
        retire anything. The unchanged original generation therefore proves a
        previous rejected request did not dispatch a stop. A changed generation
        remains unknown here and must use its existing reconciliation protocol.
        """
        expected = snapshot.get('generation')
        def guard():
            live = self.round_reader() if callable(self.round_reader) else None
            current = self.controller.store.current()
            allocations = [a for a in (live or {}).get('actions', []) if a.get('kind') == 'ue_allocation']
            if (not live or not live.get('spatialDemand') or live.get('fleetLease')
                    or live.get('stage') != 'cleaning'
                    or any(live.get(k) != snapshot.get(k) for k in ('roundId','requestId','generation'))
                    or not current or current['generation'] != expected
                    or len(allocations) != 1 or allocations[0].get('accepted') is not True
                    or allocations[0].get('reused') is not False
                    or allocations[0].get('generation') != expected
                    or current['desired'] != allocations[0].get('counts')
                    or current['desired'] != slice_counts(live['allocation'])):
                raise EvidenceConflict('Exact unchanged spatial allocation required for round stop')
        guard()
        return await self.controller.request(dict.fromkeys(SLICES, 0),
            expected_generation=expected, admission_guard=guard)

    def prepare_spatial(self, body):
        """No group-greedy execution authority; pure city_model planning is separate."""
        raise RoundRuntimeBlocked("startup_executor_not_configured")

    def verify_spatial_bindings(self, snapshot):
        from backend.onprem.runtime.sources.ran import commissioned_readouts
        from backend.onprem.domain.evidence.sessions import verify_bindings
        current = self.controller.store.current()
        if not current or current['generation'] != snapshot['generation']:
            raise EvidenceConflict('Spatial UE generation changed')
        allocation = current['allocation']
        if snapshot.get('fixedPopulation'):
            selected = {r['deviceId'] for r in snapshot['fixedPopulation']['allocations']}
            allocation = [r for r in allocation if (r.get('device') or {}).get('device_id') in selected]
            if len(allocation) != len(selected):
                raise EvidenceIntegrityFault('Fixed resident spatial allocation is incomplete')
        # Native attachment is checked against the exact current deployment;
        # historical display topology IDs cannot authorize a different gNB.
        return dict(verify_bindings(allocation, commissioned_readouts(self.controller.driver)),
            generation=current['generation'],topologyRevision=snapshot['spatialDemand']['topologyRevision'])
