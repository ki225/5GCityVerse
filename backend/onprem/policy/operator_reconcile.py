"""Explicit fail-closed operator release reconciliation for on-prem rounds."""
from __future__ import annotations

from argparse import ArgumentParser
from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import time
from urllib.error import HTTPError
from urllib.parse import quote, urlsplit
from urllib.request import Request, urlopen
from uuid import UUID

from backend.onprem.scenarios.rounds import RoundConflict, RoundLedger, maintenance_digest, maintenance_pending
from backend.onprem.runtime.ue import SLICES, seconds, timestamp


class OperatorReconcileBlocked(RoundConflict):
    pass


def _uuid(value):
    try:
        return type(value) is str and str(UUID(value)) == value
    except (TypeError, ValueError, AttributeError):
        return False


def _fresh(value, now=None):
    try:
        return -1 <= (time.time() if now is None else now) - seconds(value) <= 15
    except (TypeError, ValueError):
        return False


def _read_json(path, *, limit=1_000_000):
    try:
        raw = Path(path).read_bytes()
        if len(raw) > limit:
            raise ValueError("file too large")
        return json.loads(raw)
    except (OSError, ValueError, TypeError) as exc:
        raise OperatorReconcileBlocked("Invalid pinned operator artifact") from exc


def _bundle_digest(path):
    root = Path(path)
    if not root.is_dir() or root.is_symlink():
        raise OperatorReconcileBlocked("Operator bundle path is unavailable")
    digest = hashlib.sha256()
    seen = 0
    for item in sorted(p for p in root.rglob("*") if p.is_file()):
        if item.is_symlink():
            raise OperatorReconcileBlocked("Operator bundle contains a symlink")
        rel = item.relative_to(root).as_posix()
        raw = item.read_bytes()
        digest.update(rel.encode())
        digest.update(b"\0")
        digest.update(hashlib.sha256(raw).hexdigest().encode())
        digest.update(b"\n")
        seen += 1
    if seen == 0:
        raise OperatorReconcileBlocked("Operator bundle is empty")
    return digest.hexdigest()


def _check_bundle(path, expected_id, expected_sha256):
    path = Path(path)
    if path.name != expected_id or not re.fullmatch(r"[A-Za-z0-9_.-]{1,96}", expected_id):
        raise OperatorReconcileBlocked("Operator bundle identifier mismatch")
    if not re.fullmatch(r"[0-9a-f]{64}", expected_sha256 or ""):
        raise OperatorReconcileBlocked("Operator bundle digest pin is required")
    actual = _bundle_digest(path)
    if actual != expected_sha256:
        raise OperatorReconcileBlocked("Operator bundle digest mismatch")
    return actual


def _check_bundles(release_bundle, nf_bundle, pcf_bundle, release_bundle_id, nf_bundle_id, pcf_bundle_id,
                   release_bundle_sha256, nf_bundle_sha256, pcf_bundle_sha256):
    digests = {
        release_bundle_id: _check_bundle(release_bundle, release_bundle_id, release_bundle_sha256),
        nf_bundle_id: _check_bundle(nf_bundle, nf_bundle_id, nf_bundle_sha256),
        pcf_bundle_id: _check_bundle(pcf_bundle, pcf_bundle_id, pcf_bundle_sha256),
    }
    return digests, hashlib.sha256(json.dumps(digests, sort_keys=True).encode()).hexdigest()


def _recheck_bundles_unchanged(*args):
    try:
        return _check_bundles(*args)
    except OperatorReconcileBlocked as exc:
        raise OperatorReconcileBlocked("Operator bundle digest changed before commit") from exc


def _identity_rows(snapshot):
    rows = snapshot.get("perUe")
    if not isinstance(rows, list) or not rows:
        raise OperatorReconcileBlocked("Round lacks original UE identities")
    output = {}
    ue_ips, sm_refs, pfcp, tun_bindings = set(), set(), set(), set()
    for row in rows:
        supi = row.get("supi")
        pod_uid = row.get("podUid")
        session_id, sm_ref = row.get("sessionId"), row.get("smContextRef")
        ue_ip, tun, seid = row.get("ueIp"), row.get("tun"), row.get("pfcpSeid")
        if (not isinstance(supi, str) or not re.fullmatch(r"imsi-[0-9]{15}", supi)
                or not isinstance(pod_uid, str) or not pod_uid or supi in output
                or not isinstance(session_id, str) or not session_id
                or not isinstance(sm_ref, str) or not sm_ref
                or not isinstance(ue_ip, str) or not ue_ip
                or not isinstance(tun, str) or not tun):
            raise OperatorReconcileBlocked("Original UE identity set is malformed or reused")
        if ue_ip in ue_ips or sm_ref in sm_refs or (pod_uid, tun) in tun_bindings:
            raise OperatorReconcileBlocked("Original UE identity set is malformed or reused")
        if isinstance(seid, str) and seid:
            owner = (row.get("upf"), seid)
            if owner in pfcp:
                raise OperatorReconcileBlocked("Original UE identity set is malformed or reused")
            pfcp.add(owner)
        output[supi] = {key: row.get(key) for key in
                        ("supi", "podUid", "sessionId", "smContextRef", "pfcpSeid",
                         "ueIp", "tun", "upf", "slice", "scenario", "dnn", "sst", "sd",
                         "upfEpoch")}
        ue_ips.add(ue_ip)
        sm_refs.add(sm_ref)
        tun_bindings.add((pod_uid, tun))
    return output


def _validate_round_lineage(current, archived, *, expected_round_id, expected_generation):
    if (current.get("roundId") != expected_round_id or archived.get("roundId") != expected_round_id
            or current.get("generation") != expected_generation or archived.get("generation") != expected_generation
            or current.get("stage") != "cleaning" or current.get("executionOutcome") != "failed"
            or current.get("cleanupStatus") == "verified"):
        raise OperatorReconcileBlocked("Operator reconciliation target is not the expected failed cleaning round")
    if archived.get("stage") != "cleaning" or archived.get("executionOutcome") != "failed":
        raise OperatorReconcileBlocked("Archived round lineage is not failed cleaning state")
    if maintenance_pending(current):
        raise OperatorReconcileBlocked("Maintenance or epoch reservation is unresolved")
    detached = [row for row in current.get("actions", [])
                if row.get("kind") == "traffic_window"
                and row.get("executionMode") == "detached-shard-v1"]
    if detached and any(row.get("cleanupVerified") is not True for row in detached):
        raise OperatorReconcileBlocked("Detached traffic cleanup is not durably verified")
    if _identity_rows(current) != _identity_rows(archived):
        raise OperatorReconcileBlocked("Archived original UE lineage does not match current round")
    return _identity_rows(current)


def _zero_generation(store, expected_generation):
    current = store.current()
    if (not current or current.get("generation") != expected_generation
            or current.get("allocation") not in ([], None)
            or current.get("desired") != dict.fromkeys(SLICES, 0)):
        raise OperatorReconcileBlocked("Current UE intent is not the expected unchanged zero generation")
    return deepcopy(current)


def _validate_external_release(release_bundle, nf_bundle, pcf_bundle, identities, *, expected_round_id, expected_generation, expected_current_generation):
    archived = _read_json(Path(release_bundle) / "round-before.json")
    stop_intent = _read_json(Path(release_bundle) / "persistent-stop-intent.json")
    if (stop_intent.get("previousGeneration") != expected_generation or
            stop_intent.get("current", {}).get("generation") != expected_current_generation or
            stop_intent.get("current", {}).get("desired") != dict.fromkeys(SLICES, 0)):
        raise OperatorReconcileBlocked("Persistent zero intent is not bound to the expected generation")
    nf = _read_json(Path(nf_bundle) / "final-independent-readback.json")
    pcf = _read_json(Path(pcf_bundle) / "final-known10.json")
    supis = set(identities)
    summary = nf.get("summary", {})
    if (summary.get("scope") != "operator teardown, not normal round completion or global SMF inventory"
            or summary.get("amfEmpty") is not True or summary.get("smfHealth") is not True
            or summary.get("knownFullSmfRefsAbsent") != len(supis)
            or summary.get("knownSmPoliciesAbsent") != len(supis)):
        raise OperatorReconcileBlocked("External NF release receipt is incomplete")
    upf = summary.get("upf", {})
    if set(upf) != set(SLICES) or any(upf[name].get(key) != 0 for name in SLICES for key in ("sessions", "residuals", "pdrs", "qers")):
        raise OperatorReconcileBlocked("External UPF absence receipt is incomplete")
    results = nf.get("results")
    if not isinstance(results, list):
        raise OperatorReconcileBlocked("External NF readback results are missing")
    smf_absent, sm_policy_absent = set(), set()
    for item in results:
        name = item.get("name", "")
        if item.get("http") == 404 and name.startswith("smf:"):
            smf_absent.add(name.split(":", 1)[1])
        if item.get("http") == 404 and name.startswith("sm-policy:"):
            sm_policy_absent.add(name.split(":", 1)[1])
    if smf_absent != supis or sm_policy_absent != supis:
        raise OperatorReconcileBlocked("External original-session absence is incomplete")
    policy_ids = []
    for path in Path(release_bundle).glob("pcf-release-*.json"):
        receipt = _read_json(path)
        policy_id = receipt.get("policyAssociationId") or receipt.get("policyId")
        if isinstance(policy_id, str):
            policy_ids.append(policy_id)
    applied_policy = [row for row in archived.get("actions", [])
                      if row.get("kind") == "policy_plan"
                      and row.get("applied") is True]
    if not policy_ids and (applied_policy or pcf != []):
        raise OperatorReconcileBlocked("External PCF release receipts are missing")
    closed = {item.get("policyAssociationId") for item in pcf if item.get("http") == 404}
    if set(policy_ids) - closed:
        raise OperatorReconcileBlocked("External PCF absence readback is incomplete")
    if archived.get("roundId") != expected_round_id:
        raise OperatorReconcileBlocked("External release bundle belongs to another round")
    return archived, policy_ids


def _validate_native_absence(proof, *, expected_current_generation):
    required = {"trafficStopped", "policiesAbsent", "rulesRestored", "uesReleased", "podsAbsent"}
    if (not isinstance(proof, dict) or any(proof.get(key) is not True for key in required)
            or not _fresh(proof.get("observedAt"))):
        raise OperatorReconcileBlocked("Fresh native release proof is incomplete")
    if proof.get("scope") != "known-round-and-managed-runtime":
        raise OperatorReconcileBlocked("Fresh native release proof scope is unsupported")
    output = deepcopy(proof)
    output["scope"] = "operator-known-round-and-managed-runtime"
    output["currentIntentGeneration"] = expected_current_generation
    output["normalGracefulTeardown"] = False
    output["globalInventoryClaim"] = False
    return output


def _native_release_proof(native_resources, snapshot):
    method = getattr(native_resources, "_release_proof", None)
    if not callable(method):
        raise OperatorReconcileBlocked("Native release resources are not wired; refusing synthetic proof")
    return method(deepcopy(snapshot))


def _validate_original_absence(verifier, identities, policy_ids):
    method = getattr(verifier, "verify", verifier if callable(verifier) else None)
    if not callable(method):
        raise OperatorReconcileBlocked("Fresh original-session absence verifier is not wired")
    result = method(deepcopy(identities), list(policy_ids))
    if not isinstance(result, dict) or result.get("absent") is not True or not _fresh(result.get("observedAt")):
        raise OperatorReconcileBlocked("Fresh original-session absence is incomplete")
    if set(result.get("supis", [])) != set(identities) or set(result.get("policyIds", [])) != set(policy_ids):
        raise OperatorReconcileBlocked("Fresh original-session absence is incomplete")
    return result


class HttpOriginalAbsenceVerifier:
    """Read-only live SMF/PCF absence checks for original archived identities."""
    def __init__(self, *, smf_base="", pcf_base="", token="", fetch=None):
        self.smf_base = str(smf_base).rstrip("/")
        self.pcf_base = str(pcf_base).rstrip("/")
        self.token = token
        self.fetch = fetch or self._fetch

    def _fetch(self, url):
        headers = {"Authorization": "Bearer " + self.token} if self.token else {}
        try:
            with urlopen(Request(url, headers=headers), timeout=5) as response:
                raw = response.read(1_000_001)
                return response.status, json.loads(raw) if raw else None
        except HTTPError as exc:
            raw = exc.read(1_000_001)
            return exc.code, json.loads(raw) if raw else None

    def _smf_url(self, ref):
        # The native collector stores the complete urn:uuid reference, not a
        # routable URL. Never send the OAM credential to an archived arbitrary URL.
        if not isinstance(ref, str) or not ref.startswith("urn:uuid:") or not _uuid(ref[9:]):
            raise OperatorReconcileBlocked("Original SMF reference is not a complete URN UUID")
        base = self._base(self.smf_base, "/nsmf-oam/v1")
        return base + "/nsmf-oam/v1/ue-pdu-session-info/" + quote(ref, safe="")

    @staticmethod
    def _base(value, suffix):
        parsed = urlsplit(value)
        if (parsed.scheme not in ("http", "https") or not parsed.hostname or
                parsed.username or parsed.password or parsed.query or parsed.fragment or
                parsed.path not in ("", "/", suffix)):
            raise OperatorReconcileBlocked("Read-only observation base URL is invalid")
        return value.rstrip("/").removesuffix(suffix)

    def _pcf_url(self, policy_id, *, am=False):
        if not self.pcf_base:
            raise OperatorReconcileBlocked("PCF policy absence base URL is not configured")
        if not re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", policy_id):
            raise OperatorReconcileBlocked("Original PCF policy identifier is invalid")
        base = self._base(self.pcf_base, "/npcf-policyauthorization/v1")
        route = "/npcf-am-policy-control/v1/policies/" if am else "/npcf-smpolicycontrol/v1/sm-policies/"
        return base + route + quote(policy_id, safe="")

    def verify(self, identities, policy_ids):
        started = time.time()
        smf = self._base(self.smf_base, "/nsmf-oam/v1")
        pcf = self._base(self.pcf_base, "/npcf-policyauthorization/v1")
        if self.fetch(smf + "/nsmf-oam/v1/")[0] != 200:
            raise OperatorReconcileBlocked("SMF OAM health is unavailable")
        probes = []
        for supi, row in identities.items():
            if not re.fullmatch(r"imsi-[0-9]{15}", supi) or not re.fullmatch(r"[1-9][0-9]*", row["sessionId"]):
                raise OperatorReconcileBlocked("Original session identity is invalid")
            probes.extend([(self._smf_url(row["smContextRef"]), "smf"),
                           (self._pcf_url(supi + "-" + row["sessionId"]), "policy"),
                           (pcf + "/npcf-oam/v1/am-policy/" + supi, "inventory")])
        # The archived association IDs identify AM policies, not SM policies.
        probes.extend((self._pcf_url(policy_id, am=True), "policy") for policy_id in policy_ids)
        def check(probe):
            url, kind = probe
            status, body = self.fetch(url)
            if kind == "inventory" and status == 200 and body == []:
                return
            if status == 404 and (kind == "smf" or
                    isinstance(body, dict) and body.get("cause") == "CONTEXT_NOT_FOUND"):
                return
            raise OperatorReconcileBlocked("Fresh original SMF/PCF absence is incomplete")
        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(check, probes))
        return {"absent": True, "supis": sorted(identities), "policyIds": sorted(policy_ids),
                "observedAt": timestamp(started)}


def _operator_policy_clear_from_environment(project_root):
    from backend.onprem.policy.policy_safety import policy_inventory_clear, policy_quarantine_clear
    quarantine = Path(os.environ.get("CITYVERSE_ONPREM_POLICY_QUARANTINE",
                                     project_root / ".tmp" / "onprem-policy-quarantine.json"))
    inventory = Path(os.environ.get("CITYVERSE_ONPREM_POLICY_JOURNAL_INVENTORY",
                                   project_root / ".tmp" / "onprem-policy-journal-inventory.json"))
    return quarantine.is_absolute() and inventory.is_absolute() and policy_quarantine_clear(quarantine) and policy_inventory_clear(inventory)


class _NativeProviderContext:
    def __init__(self, store, driver, adapter):
        self.store, self.driver, self.adapter = store, driver, adapter


def _readonly_provider_context():
    project_root = Path(__file__).resolve().parents[3]
    try:
        from dotenv import load_dotenv
        load_dotenv(project_root / ".env", override=False)
    except ImportError:
        pass
    from backend.onprem.evidence.collector import NativeCollector, configured_native_collector
    from backend.onprem.runtime.kubeadm import INIT_IMAGE
    from backend.onprem.policy.policy_traffic import IperfCapabilityTraffic
    from backend.onprem.scenarios.round_runtime import NativeRoundResources
    from backend.onprem.runtime.ue import GenerationStore

    store = GenerationStore(Path(os.environ.get(
        "CITYVERSE_ONPREM_UE_STATE_FILE", project_root / ".tmp" / "onprem-ue.sqlite3")))
    ran_backend = os.environ.get("CITYVERSE_ONPREM_RAN_BACKEND", "free-ran-ue")
    if ran_backend != "free-ran-ue":
        raise OperatorReconcileBlocked("Only free-ran-ue is supported as the on-prem RAN backend")
    from backend.onprem.runtime.free_ran_ue import FreeRanKubeadmDriver, UE_IMAGE
    driver_class = FreeRanKubeadmDriver
    ue_image = os.environ.get("CITYVERSE_ONPREM_FREE_RAN_UE_IMAGE", UE_IMAGE)
    driver = driver_class(
        os.environ.get("CITYVERSE_ONPREM_KUBE_CONTEXT", ""),
        os.environ.get("CITYVERSE_ONPREM_NAMESPACE", "free5gc-onprem"),
        batch_size=int(os.environ.get("CITYVERSE_ONPREM_UE_BATCH_SIZE", "50")),
        batch_interval=float(os.environ.get("CITYVERSE_ONPREM_UE_BATCH_INTERVAL", "30")),
        tempo_ms=int(os.environ.get("CITYVERSE_ONPREM_UE_TEMPO_MS", "500")),
        image=ue_image,
        init_image=os.environ.get("CITYVERSE_ONPREM_UE_INIT_IMAGE", INIT_IMAGE),
        traffic_enabled=True)
    adapter = configured_native_collector(store, driver)
    if not isinstance(adapter, NativeCollector) or adapter.driver is not driver:
        raise OperatorReconcileBlocked("Native release collector is not wired; refusing synthetic proof")
    if not _operator_policy_clear_from_environment(project_root):
        raise OperatorReconcileBlocked("Policy journal or quarantine is not quiet")
    kubeconfig = Path(os.environ.get("KUBECONFIG", ""))
    if not kubeconfig.is_absolute() or not kubeconfig.is_file():
        raise OperatorReconcileBlocked("Explicit read-only KUBECONFIG is required")
    controller = _NativeProviderContext(store, driver, adapter)
    traffic = IperfCapabilityTraffic(os.environ.get("CITYVERSE_KUBECTL", "kubectl"),
                                     kubeconfig, driver.context, driver.namespace)
    resources = NativeRoundResources(controller, traffic,
                                     policy_quiet=lambda: _operator_policy_clear_from_environment(project_root))
    absence = HttpOriginalAbsenceVerifier(
        smf_base=os.environ.get("CITYVERSE_ONPREM_SMF_OAM_URL", ""),
        pcf_base=os.environ.get("CITYVERSE_ONPREM_PCF_BASE_URL", ""),
        token=os.environ.get("CITYVERSE_ONPREM_OAM_TOKEN", ""))
    ledger = RoundLedger(Path(os.environ.get(
        "CITYVERSE_ONPREM_ROUND_STATE_FILE", project_root / ".tmp" / "onprem-rounds.sqlite3")))
    from backend.onprem.policy.pcf_absence import PcfRoundAbsence
    resources.pcf_absence = PcfRoundAbsence(
        driver, ledger.current, release_reader=ledger.released_snapshot_matches)
    return ledger, store, resources, absence, (lambda: _operator_policy_clear_from_environment(project_root)), StateFileLock(store.path)


def reconcile_operator_release(*, ledger, store, collector, policy_quiet, expected_round_id,
                               expected_generation, expected_current_generation, release_bundle,
                               nf_bundle, pcf_bundle, release_bundle_id, nf_bundle_id, pcf_bundle_id,
                               release_bundle_sha256, nf_bundle_sha256, pcf_bundle_sha256,
                               original_absence, lock=None, execute=True):
    if lock is None or not callable(getattr(lock, "acquire", None)) or not callable(getattr(lock, "release", None)):
        raise OperatorReconcileBlocked("Controller state lock is mandatory")
    if not _uuid(expected_round_id) or type(expected_generation) is not int or type(expected_current_generation) is not int:
        raise OperatorReconcileBlocked("Expected round and generation identifiers are required")
    digests, bundle_digest = _check_bundles(
        release_bundle, nf_bundle, pcf_bundle, release_bundle_id, nf_bundle_id, pcf_bundle_id,
        release_bundle_sha256, nf_bundle_sha256, pcf_bundle_sha256)
    current = ledger.current()
    recorded = current.get("releaseProof", {}).get("operatorReconciliation", {})
    if (current.get("roundId") == expected_round_id and current.get("stage") == "completed"
            and current.get("executionOutcome") in ("failed", "cancelled")
            and recorded.get("bundleDigest") == bundle_digest
            and recorded.get("generation") == expected_generation
            and recorded.get("currentIntentGeneration") == expected_current_generation):
        return current
    archived = _read_json(Path(release_bundle) / "round-before.json")
    identities = _validate_round_lineage(current, archived, expected_round_id=expected_round_id,
                                         expected_generation=expected_generation)
    external, policy_ids = _validate_external_release(release_bundle, nf_bundle, pcf_bundle, identities,
        expected_round_id=expected_round_id, expected_generation=expected_generation,
        expected_current_generation=expected_current_generation)
    if external != archived:
        raise OperatorReconcileBlocked("Archived round lineage changed during validation")
    if policy_quiet() is not True:
        raise OperatorReconcileBlocked("Policy journal or quarantine is not quiet")
    before = _zero_generation(store, expected_current_generation)
    if lock is not None:
        lock.acquire()
    try:
        final_digests, final_bundle_digest = _recheck_bundles_unchanged(
            release_bundle, nf_bundle, pcf_bundle, release_bundle_id, nf_bundle_id, pcf_bundle_id,
            release_bundle_sha256, nf_bundle_sha256, pcf_bundle_sha256)
        if final_digests != digests or final_bundle_digest != bundle_digest:
            raise OperatorReconcileBlocked("Operator bundle digest changed before commit")
        current_locked = ledger.current()
        identities_locked = _validate_round_lineage(current_locked, archived, expected_round_id=expected_round_id,
                                                    expected_generation=expected_generation)
        if identities_locked != identities:
            raise OperatorReconcileBlocked("Original UE lineage changed before commit")
        if policy_quiet() is not True:
            raise OperatorReconcileBlocked("Policy journal or quarantine is not quiet")
        before_locked = _zero_generation(store, expected_current_generation)
        if before_locked != before:
            raise OperatorReconcileBlocked("UE intent changed before native collection")
        native = _native_release_proof(collector, current_locked)
        try:
            after = _zero_generation(store, expected_current_generation)
        except OperatorReconcileBlocked as exc:
            raise OperatorReconcileBlocked("UE intent changed during native collection") from exc
        if after != before_locked:
            raise OperatorReconcileBlocked("UE intent changed during native collection")
        proof = _validate_native_absence(native, expected_current_generation=expected_current_generation)
        original_absence_proof = _validate_original_absence(original_absence, identities, policy_ids)
        final_digests, final_bundle_digest = _recheck_bundles_unchanged(
            release_bundle, nf_bundle, pcf_bundle, release_bundle_id, nf_bundle_id, pcf_bundle_id,
            release_bundle_sha256, nf_bundle_sha256, pcf_bundle_sha256)
        if final_digests != digests or final_bundle_digest != bundle_digest:
            raise OperatorReconcileBlocked("Operator bundle digest changed before commit")
        if policy_quiet() is not True:
            raise OperatorReconcileBlocked("Policy journal or quarantine is not quiet")
        if _zero_generation(store, expected_current_generation) != before_locked:
            raise OperatorReconcileBlocked("UE intent changed before commit")
        if not _fresh(proof["observedAt"]) or not _fresh(original_absence_proof["observedAt"]):
            raise OperatorReconcileBlocked("Release evidence expired before commit")
        proof["originalIdentityDigest"] = maintenance_digest(identities)
        proof["freshOriginalAbsenceDigest"] = maintenance_digest(original_absence_proof)
        proof["externalReleaseDigest"] = maintenance_digest({
            "bundleIds": [release_bundle_id, nf_bundle_id, pcf_bundle_id],
            "digests": digests,
        })
        provenance = {
            "schema": "cityverse.operator-reconciliation/v1",
            "roundId": expected_round_id,
            "generation": expected_generation,
            "currentIntentGeneration": expected_current_generation,
            "bundleIds": [release_bundle_id, nf_bundle_id, pcf_bundle_id],
            "bundleDigest": bundle_digest,
            "operatorTeardown": True,
            "normalGracefulTeardown": False,
            "globalInventoryClaim": False,
            "nativeCollector": type(collector).__name__,
            "observedAt": proof["observedAt"],
        }
        if not execute:
            return {"roundId": expected_round_id, "stage": current_locked["stage"],
                    "executionOutcome": current_locked["executionOutcome"],
                    "cleanupStatus": current_locked["cleanupStatus"], "preflight": True,
                    "operatorReconciliation": provenance}
        return ledger.operator_reconcile_complete(expected_round_id, current_locked["sequence"], proof, provenance)
    finally:
        if lock is not None:
            lock.release()


class StateFileLock:
    def __init__(self, path):
        self.path = Path(str(path) + ".lock")
        self.handle = None

    def acquire(self):
        self.handle = self.path.open("a+b")
        try:
            if os.name == "nt":
                import msvcrt
                self.handle.seek(0)
                if not self.handle.read(1):
                    self.handle.write(b"0")
                    self.handle.flush()
                self.handle.seek(0)
                msvcrt.locking(self.handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(self.handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.handle.close()
            self.handle = None
            raise OperatorReconcileBlocked("Another runtime owns the UE state lock") from None

    def release(self):
        if self.handle is not None:
            self.handle.close()
            self.handle = None


def main(argv=None):
    parser = ArgumentParser(description="Reconcile an operator-released failed on-prem round.")
    parser.add_argument("--round-id", required=True)
    parser.add_argument("--generation", required=True, type=int)
    parser.add_argument("--current-generation", required=True, type=int)
    parser.add_argument("--execute", action="store_true",
                        help="Commit the verified ledger transition. Omit for read-only preflight.")
    for prefix in ("release", "nf", "pcf"):
        parser.add_argument(f"--{prefix}-bundle", required=True)
        parser.add_argument(f"--{prefix}-bundle-id", required=True)
        parser.add_argument(f"--{prefix}-bundle-sha256", required=True)
    args = parser.parse_args(argv)
    try:
        round_ledger, store, resources, absence, policy_quiet, lock = _readonly_provider_context()
        result = reconcile_operator_release(
            ledger=round_ledger, store=store, collector=resources,
            policy_quiet=policy_quiet, original_absence=absence, expected_round_id=args.round_id,
            expected_generation=args.generation, expected_current_generation=args.current_generation,
            release_bundle=Path(args.release_bundle).resolve(), nf_bundle=Path(args.nf_bundle).resolve(),
            pcf_bundle=Path(args.pcf_bundle).resolve(), release_bundle_id=args.release_bundle_id,
            nf_bundle_id=args.nf_bundle_id, pcf_bundle_id=args.pcf_bundle_id,
            release_bundle_sha256=args.release_bundle_sha256, nf_bundle_sha256=args.nf_bundle_sha256,
            pcf_bundle_sha256=args.pcf_bundle_sha256, lock=lock, execute=args.execute)
    except RoundConflict as exc:
        raise SystemExit(str(exc)) from None
    print(json.dumps({"roundId": result["roundId"], "stage": result["stage"],
                      "executionOutcome": result["executionOutcome"],
                      "cleanupStatus": result["cleanupStatus"],
                      "mode": "execute" if args.execute else "preflight"}, sort_keys=True))


if __name__ == "__main__":
    main(sys.argv[1:])
