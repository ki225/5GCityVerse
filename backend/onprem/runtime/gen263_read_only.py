"""Read-only gen263 preflight. Blocked receipts grant no rollout authority."""
from __future__ import annotations

import argparse
import base64
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import time

from backend.onprem.integrations.oam import NativeOamAdapter
from backend.onprem.policy.policy_safety import policy_inventory_clear, policy_quarantine_clear
from backend.onprem.runtime.exceptional_recovery import (
    AMF_CONTEXTS, AMF_NF, AMF_UID, PCF_UID, SMF_UID, V2X_UID, V2X_UPF_UID,
    Gen263ExceptionalRecovery, SUPIS, digest,
)
from backend.onprem.runtime.gen263_callback_commissioning import ReadOnlyCallbackFirstCommissioning
from backend.onprem.runtime.gen263_rollout_port import (
    Gen263KubernetesRolloutPort, PCF_POD_UID_ENV, PCF_QUARANTINE_ENV, PCF_RECEIPT_PROBE,
)
from backend.onprem.runtime.free_ran_ue import FreeRanKubeadmDriver
from backend.onprem.runtime.ue import EvidenceUnavailable, GenerationStore, SLICES, seconds

CONTEXT = "cityverse-kubeadm-lab"
NAMESPACE = "free5gc-onprem"
POD_PREFIXES = {"amf": "cityverse-free5gc-amf-amf-", "smf": "smf-",
                "pcf": "cityverse-free5gc-pcf-pcf-",
                "callback": "cityverse-af-callback-",
                **{"gnb-" + name: "gnb-" + name + "-" for name in SLICES},
                **{"upf-" + name: "upf-" + name + "-" for name in SLICES}}
PINNED_UIDS = {"amf": AMF_UID, "smf": SMF_UID, "pcf": PCF_UID,
               "gnb-v2x": V2X_UID, "upf-v2x": V2X_UPF_UID}
PCF_BOOT_IMAGE_DIGEST = "sha256:70b92564f78ec7dab5ce2f2def05ea9b13c5356ff7cf04dd0247acfb62598447"
PCF_BOOT_BINARY_DIGEST = "sha256:874355c1adf13680d2ca2c16fcc0ecdf6e5ef2cec918063a67b1ecdfe108063b"
PCF_QUARANTINE_BINARY_DIGEST = "sha256:47e72bbda1c3312537162deb42a08337a047da113412bd80981ce1e14c899299"
PCF_NF_INSTANCE_ID = "23e12894-5c6a-4fb4-8bd0-010000000007"
AMF_OAM_PATH = "/api/v1/namespaces/free5gc-onprem/services/http:cityverse-free5gc-amf-service:8080/proxy/namf-oam/v1/registered-ue-context"
UPF_PATHS = {name: f"/api/v1/namespaces/free5gc-onprem/services/http:upf-{name}-evidence:9081/proxy/v1/upf-state"
             for name in SLICES}
SMF_TOKEN_SECRET = "cityverse-smf-inventory"
CALLBACK_CLAIM = "cityverse-af-callback"
SMF_INVENTORY_SCRIPT = r'''import json,sys,urllib.request
token=sys.stdin.read(128)
if len(token)!=64 or not token.isalnum(): raise ValueError('invalid token')
class NoRedirect(urllib.request.HTTPRedirectHandler):
 def redirect_request(self,*args,**kwargs): return None
opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
request=urllib.request.Request('http://smf.free5gc-onprem.svc:8000/nsmf-oam/v1/sm-contexts',
 headers={'Authorization':'Bearer '+token})
with opener.open(request,timeout=5) as response:
 raw=response.read(2097153)
if len(raw)>2097152: raise ValueError('inventory too large')
print(json.dumps(json.loads(raw),allow_nan=False))
'''
CALLBACK_JOURNAL_SCRIPT = r'''import hashlib,json,sqlite3
db=sqlite3.connect('file:/state/callback.sqlite?mode=ro',uri=True,timeout=5)
db.execute('PRAGMA query_only=ON')
v1=db.execute('PRAGMA data_version').fetchone()[0]
schema=db.execute("SELECT type,name FROM sqlite_master WHERE type IN ('table','view','trigger') ORDER BY type,name").fetchall()
if schema!=[('table','actions'),('table','receipts')]: raise ValueError('callback schema changed')
actions=db.execute('SELECT id,fingerprint,uri FROM actions ORDER BY id').fetchall()
receipts=db.execute('SELECT id,digest,body,observed FROM receipts ORDER BY id,digest').fetchall()
if v1!=db.execute('PRAGMA data_version').fetchone()[0]: raise ValueError('callback journal changed')
payload=json.dumps([actions,receipts],sort_keys=True,separators=(',',':'),allow_nan=False).encode()
print(json.dumps({'schemaVersion':'cityverse.callback-journal-read/v1','actions':len(actions),
 'receipts':len(receipts),'sha256':hashlib.sha256(payload).hexdigest()},sort_keys=True))
'''
CALLBACK_FENCE_SCRIPT = r'''import json,urllib.request
class NoRedirect(urllib.request.HTTPRedirectHandler):
 def redirect_request(self,*args,**kwargs): return None
opener=urllib.request.build_opener(urllib.request.ProxyHandler({}),NoRedirect())
with opener.open('http://127.0.0.1:9082/internal/recovery-fence',timeout=5) as response:
 raw=response.read(8193)
if len(raw)>8192: raise ValueError('callback fence receipt too large')
print(json.dumps(json.loads(raw),allow_nan=False))
'''


def pod_incarnations(items, *, expected_uids=None, changing=None):
    """Identify the exact native pod set, including immutable image evidence."""
    if changing is not None and expected_uids is None:
        raise EvidenceUnavailable("Complete staged native Pod UID fence required")
    if expected_uids is None:
        expected_uids = PINNED_UIDS
    elif not isinstance(expected_uids, dict) or set(expected_uids) != set(POD_PREFIXES):
        raise EvidenceUnavailable("Complete staged native Pod UID fence required")
    if changing is not None and changing not in POD_PREFIXES:
        raise EvidenceUnavailable("Unknown native Pod transition")
    identities = {}
    for name, prefix in POD_PREFIXES.items():
        matches = [p for p in items if p.get("metadata", {}).get("name", "").startswith(prefix)]
        if len(matches) != 1:
            raise EvidenceUnavailable("Native Pod inventory incomplete or ambiguous")
        pod = matches[0]
        meta, status = pod.get("metadata", {}), pod.get("status", {})
        container = name if name.startswith(("gnb-", "upf-")) else name
        rows = [c for c in status.get("containerStatuses", []) if c.get("name") == container]
        if (meta.get("namespace") != NAMESPACE or meta.get("deletionTimestamp")
                or status.get("phase") != "Running" or len(rows) != 1
                or rows[0].get("ready") is not True):
            raise EvidenceUnavailable("Native Pod incarnation unavailable")
        row = rows[0]
        image_id = row.get("imageID", "")
        match = re.search(r"sha256:[0-9a-f]{64}$", image_id)
        uid = meta.get("uid")
        epoch = row.get("state", {}).get("running", {}).get("startedAt")
        if (not isinstance(uid, str) or not uid or not match
                or not isinstance(epoch, str) or not epoch):
            raise EvidenceUnavailable("Native Pod image or epoch unavailable")
        identities[name] = {"podUid": uid, "imageDigest": match.group(0),
                            "containerStartedAt": epoch, "pod": meta["name"]}
        if name in expected_uids and name != changing and uid != expected_uids[name]:
            raise EvidenceUnavailable("Pinned native Pod UID changed")
    return identities


def callback_pod_inventory(pods, replicas, deployment_uid, *, prior_uid=None):
    """Find every callback Pod from namespace-wide identity and owner evidence."""
    if (not isinstance(pods, list) or not isinstance(replicas, list)
            or not isinstance(deployment_uid, str) or not deployment_uid):
        raise EvidenceUnavailable("Callback namespace inventory unavailable")
    owned = {}
    for replica in replicas:
        meta = replica.get("metadata", {})
        owners = meta.get("ownerReferences", [])
        if (len(owners) == 1 and owners[0].get("apiVersion") == "apps/v1"
                and owners[0].get("kind") == "Deployment"
                and owners[0].get("controller") is True
                and owners[0].get("name") == CALLBACK_CLAIM
                and owners[0].get("uid") == deployment_uid):
            uid = meta.get("uid")
            if (not uid or uid in owned or meta.get("namespace") != NAMESPACE):
                raise EvidenceUnavailable("Callback ReplicaSet inventory ambiguous")
            owned[uid] = meta
    matches, seen = [], set()
    for pod in pods:
        meta = pod.get("metadata", {})
        owners = meta.get("ownerReferences", [])
        controller_uid = owners[0].get("uid") if len(owners) == 1 else None
        mounts_callback_state = any(
            volume.get("persistentVolumeClaim", {}).get("claimName") == CALLBACK_CLAIM
            for volume in pod.get("spec", {}).get("volumes", []))
        candidate = (meta.get("uid") == prior_uid or
                     str(meta.get("name", "")).startswith(POD_PREFIXES["callback"]) or
                     meta.get("labels", {}).get("app.kubernetes.io/name") == CALLBACK_CLAIM or
                     controller_uid in owned or mounts_callback_state)
        if not candidate:
            continue
        uid = meta.get("uid")
        if (not uid or uid in seen or meta.get("namespace") != NAMESPACE
                or len(owners) != 1 or owners[0].get("apiVersion") != "apps/v1"
                or owners[0].get("kind") != "ReplicaSet"
                or owners[0].get("controller") is not True
                or controller_uid not in owned
                or owners[0].get("name") != owned[controller_uid].get("name")):
            raise EvidenceUnavailable("Callback Pod owner inventory ambiguous")
        seen.add(uid)
        matches.append(pod)
    return matches


class ReadOnlyGenerationStore:
    """The plan read contract without GenerationStore's schema migration."""

    def __init__(self, path: Path):
        self.path = Path(path).resolve(strict=True)

    def _read(self, sql):
        with sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, timeout=5) as db:
            db.execute("PRAGMA query_only=ON")
            return db.execute(sql).fetchone()

    def current(self):
        row = self._read("SELECT g.*, w.last_established FROM generations g "
                         "LEFT JOIN ue_reconciliation_watchdogs w ON w.generation_id=g.id "
                         "ORDER BY g.id DESC LIMIT 1")
        return GenerationStore.decode(row)

    def exceptional_revision(self):
        row = self._read("SELECT id,status FROM generations ORDER BY id DESC LIMIT 1")
        return None if row is None else {"generation": row[0],
            "statusSha256": hashlib.sha256(row[1].encode()).hexdigest(),
            "result": json.loads(row[1])}

    def active_exceptional(self):
        if not self.journal_schema_available():
            return None
        row = self._read("SELECT phase FROM ue_exceptional_recoveries "
                         "WHERE generation_id=263")
        return None if row is None else row[0]

    def journal_schema_available(self):
        return self._read("SELECT 1 FROM sqlite_master WHERE type='table' "
                          "AND name='ue_exceptional_recoveries'") is not None

    def migration_state(self):
        if self._read("SELECT 1 FROM sqlite_master WHERE type='table' "
                      "AND name='ue_gen263_migration'") is None:
            return None
        row = self._read("SELECT state,receipt_sha,backup_path,backup_sha,status_sha "
                         "FROM ue_gen263_migration WHERE generation_id=263")
        if (row is None or row[0] != "complete" or not isinstance(row[1], str)
                or not re.fullmatch(r"[0-9a-f]{64}", row[1])
                or not isinstance(row[2], str) or not isinstance(row[3], str)
                or not re.fullmatch(r"[0-9a-f]{64}", row[3])
                or not isinstance(row[4], str) or not re.fullmatch(r"[0-9a-f]{64}", row[4])):
            return None
        backup = Path(row[2])
        receipt = backup.with_suffix(".receipt.json")
        try:
            if (not backup.is_absolute() or backup.is_symlink() or receipt.is_symlink()
                    or not backup.is_file() or not receipt.is_file()
                    or hashlib.sha256(backup.read_bytes()).hexdigest() != row[3]
                    or hashlib.sha256(receipt.read_bytes()).hexdigest() != row[1]):
                return None
        except OSError:
            return None
        current = self._read("SELECT id,status FROM generations ORDER BY id DESC LIMIT 1")
        if current is not None and (current[0] != 263
                                    or hashlib.sha256(current[1].encode()).hexdigest() != row[4]):
            return None
        return "complete"


class ReadOnlyRoundOwner:
    def __init__(self, path: Path):
        self.path = Path(path).resolve(strict=True)

    def observe(self):
        with sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, timeout=5) as db:
            db.execute("PRAGMA query_only=ON")
            open_count = db.execute("SELECT count(*) FROM rounds WHERE released=0").fetchone()[0]
            latest = db.execute("SELECT snapshot,released FROM rounds ORDER BY ordinal DESC LIMIT 1").fetchone()
            history = db.execute("SELECT snapshot FROM rounds ORDER BY ordinal").fetchall()
        if open_count:
            raise EvidenceUnavailable("Active scenario round or batch owns resources")
        if latest:
            snapshot = json.loads(latest[0])
            if latest[1] != 1 or snapshot.get("stage") != "completed":
                raise EvidenceUnavailable("Latest scenario round is unresolved")
        group_actions = 0
        for (raw,) in history:
            snapshot = json.loads(raw)
            actions = snapshot.get("actions")
            if not isinstance(actions, list) or any(not isinstance(a, dict) for a in actions):
                raise EvidenceUnavailable("Durable round action history incomplete")
            group_actions += sum(a.get("kind") in {"group_policy_plan", "group_policy_cleanup"}
                                 for a in actions)
        return {"available": True, "activeRound": False, "activeBatch": False,
                "observedAt": time.time(), "scope": "durable-round-ledger",
                "groupPolicyActions": group_actions}


class ReadOnlyPolicyOwner:
    """Inspect registered durable policy journals without inventing global zero."""

    def __init__(self, inventory: Path, quarantine: Path, *, clock=time.time):
        self.inventory = Path(inventory).resolve(strict=True)
        self.quarantine = Path(quarantine).resolve(strict=True)
        self.clock = clock

    def observe(self, *, round_source=None, upf_sources=None):
        if not policy_inventory_clear(self.inventory) or not policy_quarantine_clear(self.quarantine):
            raise EvidenceUnavailable("Registered policy journal or quarantine unresolved")
        manifest = json.loads(self.inventory.read_text(encoding="utf-8"))
        rows = []
        for name in manifest["journals"]:
            path = Path(name).resolve(strict=True)
            with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=5) as db:
                db.execute("PRAGMA query_only=ON")
                entries = db.execute("SELECT id,record FROM policy_actions ORDER BY id").fetchall()
            rows.append(entries)
        digest = hashlib.sha256(json.dumps(rows, sort_keys=True,
            separators=(",", ":"), allow_nan=False).encode()).hexdigest()
        if round_source is not None or upf_sources is not None:
            if (not isinstance(round_source, dict)
                    or round_source.get("groupPolicyActions") != 0
                    or not isinstance(upf_sources, dict) or set(upf_sources) != set(SLICES)
                    or any(row.get("qers") != 0 or row.get("available") is not True
                           for row in upf_sources.values())):
                raise EvidenceUnavailable("Durable group QER and native UPF zero proof incomplete")
        return {"available": True, "source": "registered-durable-policy-journals/v1",
                "observedAt": self.clock(), "journalCount": len(rows),
                "actionCount": sum(len(row) for row in rows), "recordsSha256": digest,
                "registeredActionsSafe": True, "groupQerInventoryComplete": False,
                "externalPolicyState": "unknown",
                "serviceGroupQerOwnerState": "unknown",
                "roundGroupActions": round_source["groupPolicyActions"] if round_source else None,
                "nativeQers": sum(row["qers"] for row in upf_sources.values()) if upf_sources else None,
                "liveRuntimeProvenance": "unavailable"}


class KubectlReadOnlyTransport:
    """Fixed GET allowlist. The gNB reader has exact Pod fences."""

    def __init__(self, runner=subprocess.run):
        self.runner = runner

    def get(self, *args):
        if args not in (("get", "namespace", "kube-system", "-o", "json"),
                        ("get", "pods", "-o", "json")):
            raise EvidenceUnavailable("Read-only Kubernetes command denied")
        command = ["kubectl", "--context", CONTEXT, "--namespace", NAMESPACE, *args]
        result = self.runner(command, text=True, capture_output=True, timeout=20, check=False)
        if result.returncode or len(result.stdout.encode()) > 8 * 1024 * 1024:
            raise EvidenceUnavailable("Kubernetes read unavailable")
        try:
            return json.loads(result.stdout)
        except ValueError:
            raise EvidenceUnavailable("Kubernetes read malformed") from None

    def get_raw(self, path):
        if path != AMF_OAM_PATH and path not in UPF_PATHS.values():
            raise EvidenceUnavailable("Native source path denied")
        command = ["kubectl", "--context", CONTEXT, "--namespace", NAMESPACE,
                   "get", "--raw", path]
        result = self.runner(command, text=True, capture_output=True, timeout=12, check=False)
        if result.returncode or len(result.stdout.encode()) > 2 * 1024 * 1024:
            raise EvidenceUnavailable("Native source read unavailable")
        try:
            return json.loads(result.stdout)
        except ValueError:
            raise EvidenceUnavailable("Native source response malformed") from None

    def _json_get(self, *args):
        command = ["kubectl", "--context", CONTEXT, "--namespace", NAMESPACE, *args]
        try:
            result = self.runner(command, text=True, capture_output=True, timeout=15, check=False)
        except (subprocess.TimeoutExpired, OSError):
            raise EvidenceUnavailable("Pinned Kubernetes evidence read unavailable") from None
        if result.returncode or len(result.stdout.encode()) > 2 * 1024 * 1024:
            raise EvidenceUnavailable("Pinned Kubernetes evidence read unavailable")
        try:
            return json.loads(result.stdout)
        except ValueError:
            raise EvidenceUnavailable("Pinned Kubernetes evidence malformed") from None

    def read_smf_token(self):
        secret = self._json_get("get", "secret", SMF_TOKEN_SECRET, "-o", "json")
        if (secret.get("metadata", {}).get("name") != SMF_TOKEN_SECRET
                or secret.get("metadata", {}).get("namespace") != NAMESPACE
                or set(secret.get("data", {})) != {"token"}):
            raise EvidenceUnavailable("Pinned SMF inventory Secret unavailable")
        try:
            token = base64.b64decode(secret["data"]["token"], validate=True).decode("ascii")
        except (ValueError, UnicodeError, KeyError, base64.binascii.Error):
            raise EvidenceUnavailable("Pinned SMF inventory Secret invalid") from None
        if len(token) != 64 or not token.isalnum():
            raise EvidenceUnavailable("Pinned SMF inventory Secret invalid")
        return token

    def read_smf_inventory(self, callback_pod, token):
        command = ["kubectl", "--context", CONTEXT, "--namespace", NAMESPACE,
                   "exec", "-i", callback_pod, "-c", "callback", "--",
                   "python", "-c", SMF_INVENTORY_SCRIPT]
        try:
            result = self.runner(command, input=token, text=True, capture_output=True,
                                 timeout=12, check=False)
        except (subprocess.TimeoutExpired, OSError):
            raise EvidenceUnavailable("Authoritative SMF inventory request unavailable") from None
        if result.returncode or len(result.stdout.encode()) > 2 * 1024 * 1024:
            raise EvidenceUnavailable("Authoritative SMF inventory request unavailable")
        try:
            return json.loads(result.stdout)
        except ValueError:
            raise EvidenceUnavailable("Authoritative SMF inventory malformed") from None

    def read_callback_journal(self, callback_pod):
        command = ["kubectl", "--context", CONTEXT, "--namespace", NAMESPACE,
                   "exec", callback_pod, "-c", "callback", "--",
                   "python", "-c", CALLBACK_JOURNAL_SCRIPT]
        try:
            result = self.runner(command, text=True, capture_output=True,
                                 timeout=12, check=False)
        except (subprocess.TimeoutExpired, OSError):
            raise EvidenceUnavailable("Callback journal read unavailable") from None
        if result.returncode or len(result.stdout.encode()) > 65536:
            raise EvidenceUnavailable("Callback journal read unavailable")
        try:
            return json.loads(result.stdout)
        except ValueError:
            raise EvidenceUnavailable("Callback journal read malformed") from None

    def read_callback_fence_receipt(self, callback_pod):
        if not re.fullmatch(r"cityverse-af-callback-[a-z0-9-]+", callback_pod):
            raise EvidenceUnavailable("Callback Pod name unavailable")
        command = ["kubectl", "--context", CONTEXT, "--namespace", NAMESPACE,
                   "exec", callback_pod, "-c", "callback", "--",
                   "python", "-c", CALLBACK_FENCE_SCRIPT]
        try:
            result = self.runner(command, text=True, capture_output=True,
                                 timeout=8, check=False)
        except (subprocess.TimeoutExpired, OSError):
            raise EvidenceUnavailable("Callback loopback fence receipt unavailable") from None
        if result.returncode or len(result.stdout.encode()) > 8192:
            raise EvidenceUnavailable("Callback loopback fence receipt unavailable")
        try:
            return json.loads(result.stdout)
        except ValueError:
            raise EvidenceUnavailable("Callback loopback fence receipt malformed") from None

    def read_pcf_boot_receipt(self, pcf_pod):
        if not re.fullmatch(r"cityverse-free5gc-pcf-pcf-[a-z0-9-]+", pcf_pod):
            raise EvidenceUnavailable("PCF Pod name unavailable")
        command = ["kubectl", "--context", CONTEXT, "--namespace", NAMESPACE,
                   "exec", pcf_pod, "-c", "pcf", "--", "/bin/sh", "-ec",
                   "wget -q -O - http://127.0.0.1:8080/npcf-oam/v1/boot-receipt"]
        try:
            result = self.runner(command, text=True, capture_output=True,
                                 timeout=8, check=False)
        except (subprocess.TimeoutExpired, OSError):
            raise EvidenceUnavailable("PCF loopback boot receipt unavailable") from None
        if result.returncode or len(result.stdout.encode()) > 8192:
            raise EvidenceUnavailable("PCF loopback boot receipt unavailable")
        try:
            return json.loads(result.stdout)
        except ValueError:
            raise EvidenceUnavailable("PCF loopback boot receipt malformed") from None

    def read_pcf_current_receipt(self, pcf_pod):
        if not re.fullmatch(r"cityverse-free5gc-pcf-pcf-[a-z0-9-]+", pcf_pod):
            raise EvidenceUnavailable("PCF Pod name unavailable")
        command = ["kubectl", "--context", CONTEXT, "--namespace", NAMESPACE,
                   "exec", pcf_pod, "-c", "pcf", "--", "/bin/sh", "-ec",
                   "wget -q -O - http://127.0.0.1:8080/npcf-oam/v1/recovery-current"]
        try:
            result = self.runner(command, text=True, capture_output=True,
                                 timeout=8, check=False)
        except (subprocess.TimeoutExpired, OSError):
            raise EvidenceUnavailable("PCF loopback current receipt unavailable") from None
        if result.returncode or len(result.stdout.encode()) > 8192:
            raise EvidenceUnavailable("PCF loopback current receipt unavailable")
        try:
            return json.loads(result.stdout)
        except ValueError:
            raise EvidenceUnavailable("PCF loopback current receipt malformed") from None

    def read_callback_lineage(self):
        pvc = self._json_get("get", "pvc", CALLBACK_CLAIM, "-o", "json")
        pv = self._json_get("get", "pv", CALLBACK_CLAIM, "-o", "json")
        return pvc, pv


class Gen263ReadOnlyObserver:
    """Collect trustworthy native sources and stop on absent coverage."""

    def __init__(self, *, cluster_uid, transport=None, gnb_driver=None, round_owner=None,
                 policy_owner=None, pcf_recovery_image_digest=None,
                 clock=time.time):
        self.cluster_uid = cluster_uid
        self.transport = transport or KubectlReadOnlyTransport()
        self.gnb_driver = gnb_driver or FreeRanKubeadmDriver(CONTEXT, NAMESPACE)
        self.round_owner = round_owner
        self.policy_owner = policy_owner
        if (pcf_recovery_image_digest is not None and
                (not isinstance(pcf_recovery_image_digest, str) or
                 not re.fullmatch(r"sha256:[0-9a-f]{64}", pcf_recovery_image_digest))):
            raise EvidenceUnavailable("Reviewed PCF registry image digest unavailable")
        self.pcf_recovery_image_digest = pcf_recovery_image_digest
        self.clock = clock
        self.last_receipt = None

    def _callback_workload_lineage(self, pod, source_checksum):
        deployment = self.transport.get("get", "deployment", CALLBACK_CLAIM, "-o", "json")
        replicas = self.transport.get("get", "replicasets", "-o", "json")
        dm, ds = deployment.get("metadata", {}), deployment.get("spec", {})
        template = ds.get("template", {})
        spec = template.get("spec", {})
        source_volumes = [v for v in spec.get("volumes", []) if v.get("name") == "source"]
        source_name = (source_volumes[0].get("configMap", {}).get("name")
                       if len(source_volumes) == 1 else None)
        expected_new_name = CALLBACK_CLAIM + "-source-gen263-" + source_checksum[:12]
        if source_name not in {CALLBACK_CLAIM + "-source", expected_new_name}:
            raise EvidenceUnavailable("Callback source ConfigMap name unavailable")
        configmap = self.transport.get("get", "configmap", source_name, "-o", "json")
        status = deployment.get("status", {})
        if (dm.get("name") != CALLBACK_CLAIM or dm.get("namespace") != NAMESPACE
                or not dm.get("uid") or dm.get("deletionTimestamp")
                or type(dm.get("generation")) is not int or dm["generation"] <= 0
                or ds.get("strategy") != {"type": "Recreate"} or ds.get("replicas") != 1
                or status.get("observedGeneration") != dm["generation"]
                or any(type(status.get(key)) is not int or status[key] != 1 for key in
                       ("replicas", "readyReplicas", "updatedReplicas", "availableReplicas"))
                or spec.get("automountServiceAccountToken") is not False
                or not isinstance(replicas, dict) or not isinstance(replicas.get("items"), list)):
            raise EvidenceUnavailable("Callback Deployment lineage unavailable")
        cm_meta, data = configmap.get("metadata", {}), configmap.get("data")
        if (cm_meta.get("name") != source_name
                or cm_meta.get("namespace") != NAMESPACE or not cm_meta.get("uid")
                or (source_name == expected_new_name and configmap.get("immutable") is not True)
                or cm_meta.get("deletionTimestamp") or not isinstance(data, dict)
                or set(data) != {"onprem__policy__policy_callback.py",
                                 "onprem__api__policy_callback_asgi.py"}
                or not all(isinstance(v, str) for v in data.values())
                or hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()
                   != source_checksum
                or template.get("metadata", {}).get("annotations", {}).get("checksum/callback-source")
                   != source_checksum):
            raise EvidenceUnavailable("Callback ConfigMap source lineage unavailable")
        callback_containers = [c for c in spec.get("containers", []) if c.get("name") == "callback"]
        if (len(source_volumes) != 1
                or source_volumes[0].get("configMap", {}).get("name") != source_name
                or len(callback_containers) != 1
                or {"name": "source", "mountPath": "/opt/cityverse/backend", "readOnly": True}
                   not in callback_containers[0].get("volumeMounts", [])
                or {"name": "state", "mountPath": "/state"}
                   not in callback_containers[0].get("volumeMounts", [])):
            raise EvidenceUnavailable("Callback source or journal volume lineage unavailable")
        owners = pod.get("metadata", {}).get("ownerReferences", [])
        if (len(owners) != 1 or owners[0].get("kind") != "ReplicaSet"
                or owners[0].get("apiVersion") != "apps/v1"
                or owners[0].get("controller") is not True
                or not owners[0].get("uid") or not owners[0].get("name")):
            raise EvidenceUnavailable("Callback Pod owner unavailable")
        matches = [row for row in replicas["items"]
                   if row.get("metadata", {}).get("uid") == owners[0]["uid"]]
        if len(matches) != 1:
            raise EvidenceUnavailable("Callback ReplicaSet owner ambiguous")
        replica = matches[0]
        rm, rs = replica.get("metadata", {}), replica.get("spec", {})
        rs_template = rs.get("template", {})
        rs_owners = rm.get("ownerReferences", [])
        rs_labels = rs_template.get("metadata", {}).get("labels", {})
        labels = template.get("metadata", {}).get("labels", {})
        hash_label = rs_labels.get("pod-template-hash")
        if (rm.get("name") != owners[0]["name"] or rm.get("namespace") != NAMESPACE
                or rm.get("deletionTimestamp") or len(rs_owners) != 1
                or rs_owners[0].get("apiVersion") != "apps/v1"
                or rs_owners[0].get("kind") != "Deployment"
                or rs_owners[0].get("controller") is not True
                or rs_owners[0].get("name") != CALLBACK_CLAIM
                or rs_owners[0].get("uid") != dm["uid"]
                or rs.get("replicas") != 1
                or not isinstance(hash_label, str) or not hash_label
                or rs_labels != {**labels, "pod-template-hash": hash_label}
                or rs_template.get("metadata", {}).get("annotations") !=
                   template.get("metadata", {}).get("annotations")
                or rs_template.get("spec") != spec
                or pod.get("metadata", {}).get("labels") != rs_labels):
            raise EvidenceUnavailable("Callback ReplicaSet template or Deployment owner unavailable")
        annotations = pod.get("metadata", {}).get("annotations", {})
        expected_annotations = template.get("metadata", {}).get("annotations", {})
        if (not isinstance(annotations, dict)
                or any(annotations.get(key) != value for key, value in expected_annotations.items())
                or set(annotations) - set(expected_annotations) !=
                   {"k8s.v1.cni.cncf.io/network-status"}):
            raise EvidenceUnavailable("Callback Pod annotation lineage unavailable")
        actual = deepcopy(pod.get("spec", {}))
        defaults = {"enableServiceLinks": True, "preemptionPolicy": "PreemptLowerPriority",
                    "priority": 0, "serviceAccount": "default", "serviceAccountName": "default",
                    "tolerations": [
                        {"effect": "NoExecute", "key": "node.kubernetes.io/not-ready",
                         "operator": "Exists", "tolerationSeconds": 300},
                        {"effect": "NoExecute", "key": "node.kubernetes.io/unreachable",
                         "operator": "Exists", "tolerationSeconds": 300}]}
        for key, value in defaults.items():
            if key not in spec and actual.pop(key, None) != value:
                raise EvidenceUnavailable("Callback Pod API defaults changed")
        node_name = actual.pop("nodeName", None)
        if (not isinstance(node_name, str) or not node_name
                or node_name != spec.get("nodeSelector", {}).get("kubernetes.io/hostname")
                or actual != spec):
            raise EvidenceUnavailable("Callback Pod spec differs from reviewed Deployment")
        return {"deploymentUid": dm["uid"], "deploymentGeneration": dm["generation"],
                "replicaSetUid": rm["uid"], "configMapUid": cm_meta["uid"],
                "sourceConfigMapName": source_name,
                "templateSha256": digest(template)}

    def _callback_source(self, items, identities):
        matches = [p for p in items if p.get("metadata", {}).get("name") ==
                   identities["callback"]["pod"]]
        if len(matches) != 1:
            raise EvidenceUnavailable("Callback Pod identity unavailable")
        pod = matches[0]
        volumes = [v for v in pod.get("spec", {}).get("volumes", []) if v.get("name") == "state"]
        containers = [c for c in pod.get("spec", {}).get("containers", []) if c.get("name") == "callback"]
        if (len(volumes) != 1 or volumes[0].get("persistentVolumeClaim", {}).get("claimName") != CALLBACK_CLAIM
                or len(containers) != 1 or not any(m.get("name") == "state" and m.get("mountPath") == "/state"
                                                  for m in containers[0].get("volumeMounts", []))):
            raise EvidenceUnavailable("Callback Pod does not mount pinned journal claim")
        env = containers[0].get("env", [])
        selected = [row for row in env if row.get("name") == "CITYVERSE_AF_RECOVERY_FENCE"]
        if len(selected) > 1 or (selected and selected[0] !=
                {"name": "CITYVERSE_AF_RECOVERY_FENCE", "value": "1"}):
            raise EvidenceUnavailable("Callback fence mode ambiguous")
        fenced = bool(selected)
        source_checksum = pod.get("metadata", {}).get("annotations", {}).get("checksum/callback-source")
        if fenced and (not isinstance(source_checksum, str)
                       or not re.fullmatch(r"[0-9a-f]{64}", source_checksum)):
            raise EvidenceUnavailable("Callback fenced source checksum unavailable")
        if fenced and [row for row in env if row.get("name") == "CITYVERSE_AF_POD_UID"] != [
                {"name": "CITYVERSE_AF_POD_UID", "valueFrom": {"fieldRef": {"fieldPath": "metadata.uid"}}}]:
            raise EvidenceUnavailable("Callback Pod UID Downward API unavailable")
        pvc, pv = self.transport.read_callback_lineage()
        pvc_meta, pv_meta = pvc.get("metadata", {}), pv.get("metadata", {})
        if (pvc_meta.get("name") != CALLBACK_CLAIM or pvc_meta.get("namespace") != NAMESPACE
                or not pvc_meta.get("uid") or pvc.get("status", {}).get("phase") != "Bound"
                or pvc.get("spec", {}).get("volumeName") != CALLBACK_CLAIM
                or pv_meta.get("name") != CALLBACK_CLAIM or not pv_meta.get("uid")
                or pv.get("status", {}).get("phase") != "Bound"
                or pv.get("spec", {}).get("claimRef", {}).get("uid") != pvc_meta["uid"]
                or pv.get("spec", {}).get("claimRef", {}).get("namespace") != NAMESPACE
                or pv.get("spec", {}).get("claimRef", {}).get("name") != CALLBACK_CLAIM
                or pv.get("spec", {}).get("local", {}).get("path") != "/var/lib/cityverse-af-callback"
                or pv.get("spec", {}).get("persistentVolumeReclaimPolicy") != "Retain"):
            raise EvidenceUnavailable("Callback PVC/PV lineage unavailable")
        journal = self.transport.read_callback_journal(identities["callback"]["pod"])
        if (not isinstance(journal, dict)
                or journal.get("schemaVersion") != "cityverse.callback-journal-read/v1"
                or any(type(journal.get(key)) is not int or journal[key] < 0
                       for key in ("actions", "receipts"))
                or not re.fullmatch(r"[0-9a-f]{64}", journal.get("sha256", ""))):
            raise EvidenceUnavailable("Callback journal full-table read unavailable")
        source = {"available": True, "source": "callback-current-journal-full-table/v1",
                "observedAt": self.clock(), "podUid": identities["callback"]["podUid"],
                "imageDigest": identities["callback"]["imageDigest"],
                "bootEpoch": identities["callback"]["containerStartedAt"],
                "pvcUid": pvc_meta["uid"], "pvUid": pv_meta["uid"],
                "actions": journal["actions"], "receipts": journal["receipts"],
                "recordsSha256": journal["sha256"],
                "sourceChecksum": source_checksum if isinstance(source_checksum, str)
                                  and re.fullmatch(r"[0-9a-f]{64}", source_checksum) else None,
                "prePcfState": "unknown", "readWriteFence": "unavailable"}
        if not fenced:
            return source  # Old live callback: journal alone cannot prove a write fence.
        raw = self.transport.read_callback_fence_receipt(identities["callback"]["pod"])
        workload = self._callback_workload_lineage(pod, source_checksum)
        namespace_matches = callback_pod_inventory(
            items, self.transport.get("get", "replicasets", "-o", "json").get("items"),
            workload["deploymentUid"])
        if (len(namespace_matches) != 1 or
                namespace_matches[0].get("metadata", {}).get("uid") != identities["callback"]["podUid"]):
            raise EvidenceUnavailable("Callback Pod overlap or namespace inventory ambiguous")
        if workload["sourceConfigMapName"] != CALLBACK_CLAIM + "-source-gen263-" + source_checksum[:12]:
            raise EvidenceUnavailable("Callback fenced immutable source lineage unavailable")
        if not isinstance(raw, dict) or set(raw) != {
                "source", "podUid", "fenceEpoch", "observedAt", "readWriteFence", "inFlight",
                "actions", "receipts", "journalSha256", "complete", "atomicSnapshot"}:
            raise EvidenceUnavailable("Callback fence receipt schema unavailable")
        now = self.clock()
        if (raw["source"] != "native-callback-current-epoch/v1"
                or raw["podUid"] != identities["callback"]["podUid"]
                or not isinstance(raw["fenceEpoch"], str)
                or not re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", raw["fenceEpoch"])
                or type(raw["observedAt"]) not in (int, float)
                or not -1 <= now - raw["observedAt"] <= 15
                or raw["readWriteFence"] != "active" or raw["complete"] is not True
                or raw["atomicSnapshot"] is not True
                or type(raw["inFlight"]) is not int or raw["inFlight"] != 0
                or any(type(raw[key]) is not int or raw[key] != journal[key]
                       for key in ("actions", "receipts"))
                or raw["journalSha256"] != journal["sha256"]):
            raise EvidenceUnavailable("Callback fence receipt identity or journal mismatch")
        return {**source, "source": raw["source"], "observedAt": now,
                "fenceEpoch": raw["fenceEpoch"], "nativeObservedAt": raw["observedAt"],
                "sourceChecksum": source_checksum,
                **workload,
                "readWriteFence": "active", "inFlight": 0, "complete": True,
                "atomicSnapshot": True, "pending": raw["actions"],
                "unfinished": raw["receipts"]}

    def _pcf_boot_source(self, items, identities, *, image_digest=PCF_BOOT_IMAGE_DIGEST,
                         binary_digest=PCF_BOOT_BINARY_DIGEST, quarantine=False):
        matches = [p for p in items if p.get("metadata", {}).get("name") == identities["pcf"]["pod"]]
        if len(matches) != 1:
            raise EvidenceUnavailable("New PCF Pod identity unavailable")
        pod = matches[0]
        containers = [c for c in pod.get("spec", {}).get("containers", []) if c.get("name") == "pcf"]
        if (len(containers) != 1 or containers[0].get("image") !=
                "docker.io/cityverse/pcf@" + image_digest
                or identities["pcf"]["imageDigest"] != image_digest):
            raise EvidenceUnavailable("New PCF image digest unavailable")
        raw = self.transport.read_pcf_boot_receipt(identities["pcf"]["pod"])
        fields = {"schemaVersion", "source", "bootEpoch", "observedAt", "podUid", "pid",
                  "binarySha256", "nfInstanceId", "preListenerPoolsEmpty", "ueCount",
                  "appSessionCount", "bdtPolicyCount", "priorEpochState"}
        if quarantine:
            fields.add("amfStatusSubsCount")
        if not isinstance(raw, dict) or set(raw) != fields:
            raise EvidenceUnavailable("New PCF boot receipt schema unavailable")
        try:
            boot_time = seconds(raw["observedAt"])
            container_time = seconds(identities["pcf"]["containerStartedAt"])
        except (TypeError, ValueError):
            raise EvidenceUnavailable("New PCF boot receipt time unavailable") from None
        read_time = self.clock()
        if (raw["schemaVersion"] != 1 or raw["source"] != "pcf-process-pre-listener"
                or raw["podUid"] != identities["pcf"]["podUid"]
                or not isinstance(raw["bootEpoch"], str)
                or not re.fullmatch(r"[0-9a-f]{32}", raw["bootEpoch"])
                or type(raw["pid"]) is not int or raw["pid"] <= 0
                or raw["binarySha256"] != binary_digest
                or raw["nfInstanceId"] != PCF_NF_INSTANCE_ID
                or raw["preListenerPoolsEmpty"] is not True
                or any(type(raw[key]) is not int or raw[key] != 0 for key in
                       (("ueCount", "appSessionCount", "bdtPolicyCount", "amfStatusSubsCount")
                        if quarantine else ("ueCount", "appSessionCount", "bdtPolicyCount")))
                or raw["priorEpochState"] != "unknown"
                or not container_time - 5 <= boot_time <= read_time + 1):
            raise EvidenceUnavailable("New PCF boot receipt identity or zero unavailable")
        return {"source": "native-pcf-pre-listener-boot/v1", "observedAt": read_time,
                "bootObservedAt": boot_time, "podUid": raw["podUid"],
                "bootEpoch": raw["bootEpoch"], "sourceRevision": raw["binarySha256"],
                "nfInstanceId": raw["nfInstanceId"], "preListenerPoolsEmpty": True,
                "ueCount": 0, "appSessionCount": 0, "bdtPolicyCount": 0,
                "amfStatusSubsCount": 0 if quarantine else None,
                "priorEpochState": "unknown"}

    def _pcf_quarantine_source(self, items, identities):
        image = self.pcf_recovery_image_digest
        if image is None:
            raise EvidenceUnavailable("Reviewed PCF registry image digest unavailable")
        boot = self._pcf_boot_source(items, identities, image_digest=image,
            binary_digest=PCF_QUARANTINE_BINARY_DIGEST, quarantine=True)
        pod = next(p for p in items if p.get("metadata", {}).get("name") == identities["pcf"]["pod"])
        dep = self.transport.get("get", "deployment", "cityverse-free5gc-pcf-pcf", "-o", "json")
        replicas = self.transport.get("get", "replicasets", "-o", "json").get("items")
        dm, ds = dep.get("metadata", {}), dep.get("spec", {})
        template = ds.get("template", {})
        status = dep.get("status", {})
        owners = pod.get("metadata", {}).get("ownerReferences", [])
        if (dm.get("name") != "cityverse-free5gc-pcf-pcf" or dm.get("namespace") != NAMESPACE
                or not dm.get("uid") or dm.get("deletionTimestamp")
                or ds.get("strategy") != {"type": "Recreate"} or ds.get("replicas") != 1
                or status.get("observedGeneration") != dm.get("generation")
                or any(status.get(k) != 1 for k in
                       ("replicas", "readyReplicas", "updatedReplicas", "availableReplicas"))
                or not isinstance(replicas, list) or len(owners) != 1
                or pod.get("metadata", {}).get("namespace") != NAMESPACE
                or pod.get("metadata", {}).get("deletionTimestamp")
                or owners[0].get("apiVersion") != "apps/v1"
                or owners[0].get("kind") != "ReplicaSet" or owners[0].get("controller") is not True):
            raise EvidenceUnavailable("PCF quarantine Deployment or Pod lineage unavailable")
        matching = [r for r in replicas if r.get("metadata", {}).get("uid") == owners[0].get("uid")]
        if len(matching) != 1:
            raise EvidenceUnavailable("PCF quarantine ReplicaSet lineage unavailable")
        rs = matching[0]
        rm = rs.get("metadata", {})
        rs_owners = rm.get("ownerReferences", [])
        rs_template = rs.get("spec", {}).get("template", {})
        expected_labels = template.get("metadata", {}).get("labels", {})
        rs_labels = rs_template.get("metadata", {}).get("labels", {})
        pod_labels = pod.get("metadata", {}).get("labels", {})
        if (rm.get("name") != owners[0].get("name") or rm.get("namespace") != NAMESPACE
                or rm.get("deletionTimestamp") or len(rs_owners) != 1
                or rs_owners[0].get("apiVersion") != "apps/v1"
                or rs_owners[0].get("kind") != "Deployment"
                or rs_owners[0].get("controller") is not True
                or rs_owners[0].get("uid") != dm["uid"]
                or rs_owners[0].get("name") != dm["name"]
                or rs_template.get("spec") != template.get("spec")
                or rs_template.get("metadata", {}).get("annotations") !=
                   template.get("metadata", {}).get("annotations")
                or rs_labels != {**expected_labels,
                                 "pod-template-hash": rs_labels.get("pod-template-hash")}
                or not rs_labels.get("pod-template-hash") or pod_labels != rs_labels):
            raise EvidenceUnavailable("PCF quarantine ReplicaSet template drifted")
        selected = [c for c in template.get("spec", {}).get("containers", [])
                    if c.get("name") == "pcf"]
        actual = [c for c in pod.get("spec", {}).get("containers", []) if c.get("name") == "pcf"]
        if (len(selected) != 1 or len(actual) != 1
                or selected[0].get("image") != "docker.io/cityverse/pcf@" + image
                or actual[0].get("image") != selected[0]["image"]
                or selected[0].get("env", []).count(PCF_POD_UID_ENV) != 1
                or selected[0].get("env", []).count(PCF_QUARANTINE_ENV) != 1
                or actual[0].get("env") != selected[0].get("env")
                or selected[0].get("readinessProbe") != PCF_RECEIPT_PROBE
                or actual[0].get("readinessProbe") != PCF_RECEIPT_PROBE):
            raise EvidenceUnavailable("PCF quarantine image or probe template drifted")
        class ReadOnlyNodeAdapter:
            def __init__(self, transport):
                self.transport = transport

            def _call(self, *args):
                if args[:2] != ("get", "node"):
                    raise EvidenceUnavailable("PCF canonical Pod spec node read only")
                return self.transport.get(*args)

        # Reuse the rollout port's exact admission/default canonicalization.
        # It compares the complete Pod spec, including sidecars, init containers,
        # volumes, mounts and unknown fields, against the reviewed template.
        Gen263KubernetesRolloutPort._canonical_pod_spec(
            ReadOnlyNodeAdapter(self.transport), pod, template["spec"])
        reviewed = deepcopy(template)
        annotations = reviewed.get("metadata", {}).get("annotations", {})
        nonce = annotations.pop("cityverse.io/gen263-exceptional-rollout", None)
        if not isinstance(nonce, str) or not nonce:
            raise EvidenceUnavailable("PCF quarantine rollout nonce unavailable")
        raw = self.transport.read_pcf_current_receipt(identities["pcf"]["pod"])
        keys = {"schemaVersion", "source", "podUid", "bootEpoch", "gateEpoch",
                "binarySha256", "observedAt", "quarantineActive", "inventoryComplete",
                "inventoryScope", "currentZero", "pools", "mutations",
                "priorEpochState", "externalPolicyState", "priorEpochExternalNrfState",
                "nrfRegistrationState"}
        if not isinstance(raw, dict) or set(raw) != keys:
            raise EvidenceUnavailable("PCF quarantine current receipt schema unavailable")
        try:
            current_time = seconds(raw["observedAt"])
        except (TypeError, ValueError):
            raise EvidenceUnavailable("PCF quarantine current receipt time unavailable") from None
        pools = raw["pools"]
        counters = raw["mutations"]
        pool_keys = {"ue", "appSession", "bdtPolicy", "amfStatusSubs"}
        if (raw["schemaVersion"] != "cityverse.pcf-recovery-current/v1"
                or raw["source"] != "pcf-process-quarantine-current"
                or raw["podUid"] != boot["podUid"]
                or raw["bootEpoch"] != boot["bootEpoch"]
                or not isinstance(raw["gateEpoch"], str)
                or not re.fullmatch(r"[0-9a-f]{32}", raw["gateEpoch"])
                or raw["binarySha256"] != PCF_QUARANTINE_BINARY_DIGEST
                or raw["quarantineActive"] is not True
                or raw["inventoryComplete"] is not True
                or raw["inventoryScope"] != "current-pcf-process-four-pools-only"
                or raw["currentZero"] is not True
                or not isinstance(pools, dict) or set(pools) != pool_keys
                or any(type(pools[k]) is not int or pools[k] != 0 for k in pool_keys)
                or not isinstance(counters, dict) or set(counters) != pool_keys
                or any(not isinstance(counters[k], dict) or
                       set(counters[k]) != {"attemptedStores", "attemptedDeletes",
                                            "deniedStores", "deniedDeletes"} or
                       any(type(v) is not int or v < 0 for v in counters[k].values()) or
                       counters[k]["attemptedStores"] != counters[k]["deniedStores"] or
                       counters[k]["attemptedDeletes"] != counters[k]["deniedDeletes"]
                       for k in pool_keys)
                or raw["priorEpochState"] != "unknown"
                or raw["externalPolicyState"] != "unknown"
                or raw["priorEpochExternalNrfState"] != "unknown"
                or raw["nrfRegistrationState"] != "disabled-by-quarantine"
                or not boot["bootObservedAt"] <= current_time <= self.clock() + 1
                or self.clock() - current_time > 15):
            raise EvidenceUnavailable("PCF quarantine current inventory or gate unavailable")
        return boot, {"source": "native-pcf-quarantine-current/v1", "observedAt": self.clock(),
            "nativeObservedAt": current_time, "complete": True, "atomicSnapshot": True,
            "podUid": raw["podUid"], "bootEpoch": raw["bootEpoch"],
            "gateEpoch": raw["gateEpoch"], "binarySha256": raw["binarySha256"],
            "quarantineActive": True, "currentZero": True, "pools": deepcopy(pools),
            "mutations": deepcopy(counters), "priorEpochState": "unknown",
            "externalPolicyState": "unknown", "priorEpochExternalNrfState": "unknown",
            "nrfRegistrationState": "disabled-by-quarantine",
            "imageDigest": image, "templateSha256": digest(reviewed),
            "deploymentUid": dm["uid"], "replicaSetUid": rm["uid"],
            "rolloutNonce": nonce}

    def observe(self, *, expected_pod_uids=None, changing=None):
        receipt = {"schemaVersion": "cityverse.gen263-read-only-preflight/v1",
                   "generation": 263, "context": CONTEXT, "namespace": NAMESPACE,
                   "observedAt": self.clock(), "sources": {}, "available": False}
        self.last_receipt = receipt
        ns = self.transport.get("get", "namespace", "kube-system", "-o", "json")
        uid = ns.get("metadata", {}).get("uid") if isinstance(ns, dict) else None
        if uid != self.cluster_uid or not uid:
            raise EvidenceUnavailable("Pinned Kubernetes cluster UID changed")
        receipt["sources"]["cluster"] = {"available": True, "uid": uid,
                                            "observedAt": self.clock()}
        pods = self.transport.get("get", "pods", "-o", "json")
        items = pods.get("items") if isinstance(pods, dict) else None
        if not isinstance(items, list):
            raise EvidenceUnavailable("Pod inventory incomplete")
        ue = [p for p in items if p.get("metadata", {}).get("labels", {}).get(
              "cityverse.io/managed-by") == "onprem-ue-controller"]
        receipt["sources"]["uePods"] = {"available": True, "count": len(ue),
                                           "observedAt": self.clock()}
        if ue:
            raise EvidenceUnavailable("Owned UE Pods remain")
        def incarnations(rows):
            return pod_incarnations(rows, expected_uids=expected_pod_uids, changing=changing)
        identities = incarnations(items)
        receipt["sources"]["nativePods"] = {"available": True,
            "incarnations": identities, "observedAt": self.clock()}
        try:
            readout = self.gnb_driver.observe_gnb_contexts(parallel=True)
        except EvidenceUnavailable:
            diagnostics = getattr(self.gnb_driver, "last_gnb_diagnostics", None)
            if diagnostics is None:
                diagnostic = getattr(self.gnb_driver, "last_gnb_diagnostic", None)
                diagnostics = [diagnostic] if diagnostic is not None else []
            if (isinstance(diagnostics, list) and 1 <= len(diagnostics) <= 4
                    and all(isinstance(row, dict)
                            and set(row) == {"name", "phase", "errorType", "reasonCode"}
                            and row["name"] in (*SLICES, "all")
                            and row["phase"] in {"podGet", "infoExec", "schema", "fence"}
                            and row["errorType"] in {"EvidenceUnavailable", "TimeoutExpired",
                                                     "JSONDecodeError", "OSError", "KeyError",
                                                     "TypeError", "ValueError", "AttributeError"}
                            and row["reasonCode"] in {"pod_query_failed", "pod_identity_unavailable",
                                                      "pod_uid_fence_unavailable", "info_exec_unavailable",
                                                      "info_schema_invalid", "operation_timeout", "invalid_json"}
                            for row in diagnostics)
                    and len({row["name"] for row in diagnostics}) == len(diagnostics)):
                receipt["sources"]["gnbs"] = {"available": False, "diagnostics": diagnostics,
                                                "observedAt": self.clock()}
            raise
        rows = readout.get("readouts") if isinstance(readout, dict) else None
        if not isinstance(rows, dict) or set(rows) != set(SLICES):
            raise EvidenceUnavailable("Four exact gNB reads unavailable")
        supis = {}
        for name, row in rows.items():
            try:
                stamp = seconds(row.get("observedAt"))
            except (TypeError, ValueError):
                raise EvidenceUnavailable("gNB exact SUPI read stale or incomplete") from None
            if (not -1 <= self.clock() - stamp <= 15
                    or not isinstance(row.get("supis"), list)
                    or row["supis"] != sorted(set(row["supis"]))
                    or row.get("ueCount") != len(row["supis"])):
                raise EvidenceUnavailable("gNB exact SUPI read stale or incomplete")
            supis[name] = row["supis"]
        receipt["sources"]["gnbs"] = {"available": True, "supis": supis,
                                        "observedAt": self.clock()}
        if (any(supis[name] != [] for name in SLICES if name != "v2x")
                or supis["v2x"] not in ([], sorted(SUPIS))):
            raise EvidenceUnavailable("Exact gNB SUPI ownership changed")
        if self.round_owner is None:
            receipt["sources"]["roundBatch"] = {"available": False,
                "reason": "Explicit read-only round ledger not supplied"}
            raise EvidenceUnavailable("Round and batch ownership source unavailable")
        receipt["sources"]["roundBatch"] = self.round_owner.observe()
        contexts = self.transport.get_raw(AMF_OAM_PATH)
        if not isinstance(contexts, list) or len(contexts) not in (0, 2):
            raise EvidenceUnavailable("AMF exact UE context count changed")
        amf_rows = []
        for context in contexts:
            if not isinstance(context, dict) or context.get("Supi") not in SUPIS:
                raise EvidenceUnavailable("AMF exact UE identity changed")
            proof = context.get("ueAmbrObservation")
            try:
                producer_time = seconds(proof["observedAt"])
                ids = (int(proof["amfUeNgapId"]), int(proof["ranUeNgapId"]))
            except (KeyError, TypeError, ValueError):
                raise EvidenceUnavailable("AMF native context source unavailable") from None
            if (producer_time > self.clock() + 10
                    or proof.get("source") != "amf-active-ue-context"
                    or proof.get("nfInstanceId") != AMF_NF
                    or proof.get("supi") != context["Supi"]
                    or ids != AMF_CONTEXTS[context["Supi"]]
                    or context.get("AccessType") != "3GPP_ACCESS"
                    or context.get("PduSessions") not in (None, [])):
                raise EvidenceUnavailable("AMF native context identity or PDU changed")
            amf_rows.append({"supi": context["Supi"], "amfUeNgapId": ids[0],
                             "ranUeNgapId": ids[1], "pduSessions": 0})
        if amf_rows and {r["supi"] for r in amf_rows} != SUPIS:
            raise EvidenceUnavailable("AMF exact UE identity changed")
        receipt["sources"]["amf"] = {"available": True, "contexts": amf_rows,
                                        "nfInstanceId": AMF_NF, "observedAt": self.clock()}
        for name, path in UPF_PATHS.items():
            upf = self.transport.get_raw(path)
            try:
                age = self.clock() - seconds(upf["observedAt"])
            except (KeyError, TypeError, ValueError):
                raise EvidenceUnavailable("UPF native source unavailable") from None
            if (upf.get("schemaVersion") != "cityverse.upf/v1"
                    or upf.get("source") != "gtp5g-netlink"
                    or upf.get("available") is not True
                    or upf.get("upf") != "upf-" + name
                    or upf.get("errors") != []
                    or not -10 <= age <= 15
                    or not isinstance(upf.get("epoch"), str) or not upf["epoch"]
                    or any(upf.get(key) != [] for key in ("sessions", "pdrs", "qers", "residuals"))):
                raise EvidenceUnavailable("UPF native zero source unavailable or nonzero")
            receipt["sources"]["upf-" + name] = {"available": True,
                "epoch": upf["epoch"], "sessions": 0, "pdrs": 0,
                "qers": 0, "residuals": 0, "observedAt": self.clock()}
        after_pods = self.transport.get("get", "pods", "-o", "json").get("items")
        if (not isinstance(after_pods, list)
                or incarnations(after_pods) != identities):
            raise EvidenceUnavailable("Native Pod identity drifted during OAM/UPF reads")
        receipt["sources"]["callback"] = self._callback_source(after_pods, identities)
        if self.policy_owner is None:
            receipt["sources"]["policy"] = {"available": False,
                "reason": "Explicit registered policy journal sources not supplied"}
            raise EvidenceUnavailable("Registered policy journal source unavailable")
        upf_sources = {name: receipt["sources"]["upf-" + name] for name in SLICES}
        receipt["sources"]["policy"] = self.policy_owner.observe(
            round_source=receipt["sources"]["roundBatch"], upf_sources=upf_sources)
        policy = receipt["sources"]["policy"]
        if (not isinstance(policy, dict)
                or policy.get("source") != "registered-durable-policy-journals/v1"
                or not isinstance(policy.get("observedAt"), (int, float))
                or not re.fullmatch(r"[0-9a-f]{64}", policy.get("recordsSha256", ""))
                or type(policy.get("journalCount")) is not int
                or policy["journalCount"] < 0):
            raise EvidenceUnavailable("gen263_pcf_policy_journal_lineage_unavailable")
        token = self.transport.read_smf_token()
        smf_started_at = self.clock()
        smf_started_mono = time.monotonic()
        try:
            inventory = self.transport.read_smf_inventory(identities["callback"]["pod"], token)
        finally:
            del token
        smf_elapsed = time.monotonic() - smf_started_mono
        smf_completed_at = self.clock()
        if (not 0 <= smf_elapsed <= 15 or smf_completed_at < smf_started_at
                or abs((smf_completed_at - smf_started_at) - smf_elapsed) > 1):
            raise EvidenceUnavailable("gen263_smf_collection_bracket_invalid")
        validator = NativeOamAdapter("http://amf.invalid", "http://smf.invalid",
            authoritative_inventory=True, reference_db=None,
            inventory_max_age_seconds=15,
            wall_time=lambda: datetime.fromtimestamp(self.clock(), timezone.utc))
        contexts_by_ref, source = validator._validate_authoritative_inventory(inventory)
        if contexts_by_ref or source["bootEpoch"] != "ce519c2d-fac4-49f6-92ee-7480a402ecae":
            raise EvidenceUnavailable("Authoritative SMF inventory is nonzero or epoch changed")
        receipt["sources"]["smf"] = {"available": True,
            "source": "cityverse.smf-oam/v2:atomic-membership-and-projection",
            "observedAt": smf_completed_at, "nativeObservedAt": source["observedAt"],
            "requestStartedAt": smf_started_at,
            "requestCompletedAt": smf_completed_at,
            "requestElapsedSeconds": smf_elapsed,
            "podUid": identities["smf"]["podUid"], "bootEpoch": source["bootEpoch"],
            "complete": True, "sessions": 0}
        last_pods = self.transport.get("get", "pods", "-o", "json").get("items")
        pvc_after, pv_after = self.transport.read_callback_lineage()
        callback_source = receipt["sources"]["callback"]
        if (not isinstance(last_pods, list) or incarnations(last_pods) != identities
                or pvc_after.get("metadata", {}).get("uid") != callback_source["pvcUid"]
                or pv_after.get("metadata", {}).get("uid") != callback_source["pvUid"]
                or self.transport.read_callback_journal(identities["callback"]["pod"]).get("sha256")
                   != callback_source["recordsSha256"]):
            raise EvidenceUnavailable("Pod or callback lineage drifted during SMF read")
        if callback_source["readWriteFence"] == "active":
            later = self._callback_source(last_pods, identities)
            if (later.get("fenceEpoch") != callback_source["fenceEpoch"]
                    or later.get("podUid") != callback_source["podUid"]
                    or later.get("pvcUid") != callback_source["pvcUid"]
                    or later.get("pvUid") != callback_source["pvUid"]
                    or later.get("recordsSha256") != callback_source["recordsSha256"]
                    or any(later.get(key) != callback_source.get(key) for key in
                           ("deploymentUid", "deploymentGeneration", "replicaSetUid",
                            "configMapUid", "sourceConfigMapName", "templateSha256", "sourceChecksum"))
                    or later.get("actions") != callback_source["actions"]
                    or later.get("receipts") != callback_source["receipts"]):
                raise EvidenceUnavailable("Callback fence epoch or journal drifted during SMF read")
            receipt["sources"]["callback"] = later
        pcf_boot = pcf_current = None
        if identities["pcf"]["podUid"] != PCF_UID:
            if (self.pcf_recovery_image_digest is not None and
                    identities["pcf"]["imageDigest"] == self.pcf_recovery_image_digest):
                pcf_boot, pcf_current = self._pcf_quarantine_source(last_pods, identities)
                receipt["sources"]["pcfCurrent"] = pcf_current
            else:
                pcf_boot = self._pcf_boot_source(last_pods, identities)
            receipt["sources"]["pcfBoot"] = pcf_boot
            final_pods = self.transport.get("get", "pods", "-o", "json").get("items")
            if not isinstance(final_pods, list) or incarnations(final_pods) != identities:
                raise EvidenceUnavailable("New PCF Pod drifted during boot receipt read")
        if (policy.get("serviceGroupQerOwnerState") != "unknown"
                or policy.get("roundGroupActions") != 0
                or policy.get("nativeQers") != 0):
            raise EvidenceUnavailable("State-loss group QER preconditions unavailable")
        observed_at = self.clock()
        def native(name, **fields):
            row = identities[name]
            return {"observedAt": observed_at, "podUid": row["podUid"],
                    "imageDigest": row["imageDigest"],
                    "bootEpoch": row["containerStartedAt"], **fields}
        observation = {"observedAt": observed_at, "clusterUid": self.cluster_uid,
            "context": CONTEXT, "namespace": NAMESPACE, "uePods": [],
            "activeRound": False, "activeBatch": False, "activeRecovery": False,
            "amf": native("amf", nfInstanceId=AMF_NF, contexts=amf_rows),
            "smf": native("smf", bootEpoch=source["bootEpoch"], complete=True, sessions=0),
            "pcf": native("pcf", preResetState="unknown" if pcf_boot is None else "reset",
                          bootEpoch=pcf_boot["bootEpoch"] if pcf_boot else identities["pcf"]["containerStartedAt"],
                          nfInstanceId=PCF_NF_INSTANCE_ID if pcf_boot else None,
                          bootAttestation=pcf_boot,
                          currentState=pcf_current if pcf_current is not None else
                              {"available": False,
                               "reason": "No authoritative complete current PCF association/callback source"}),
            "gnbs": {name: native("gnb-" + name, supis=supis[name]) for name in SLICES},
            "upfs": {name: native("upf-" + name, complete=True,
                bootEpoch=upf_sources[name]["epoch"], sessions=0, pdrs=0, qers=0,
                residuals=0) for name in SLICES},
            "policy": {"observedAt": observed_at,
                "source": "durable-local-policy-journals/v1",
                "revision": policy["recordsSha256"], "ownedGroupQer": 0,
                "unfinishedCleanup": 0, "scope": "this-service-durable-journals",
                "externalPolicyState": "unknown", "serviceGroupQerOwnerState": "unknown",
                "roundGroupActions": 0, "nativeQers": 0,
                "registeredActionsSafe": True, "stateLossRequired": True},
            "callback": receipt["sources"]["callback"]}
        receipt["sources"]["pcfPolicy"] = {"available": True,
            "observedAt": policy["observedAt"],
            "source": policy["source"], "recordsSha256": policy["recordsSha256"],
            "journalCount": policy.get("journalCount"),
            "preResetState": "unknown", "externalPolicyState": "unknown",
            "newEpochBootAttestationAvailable": pcf_boot is not None,
            "newEpochCurrentStateAvailable": pcf_current is not None}
        receipt["available"] = True
        return observation


def preflight(*, ledger, cluster_uid, original_failure, original_sha256,
              observer=None, callback_commissioning=None, reviewed_pcf_candidate=None,
              reviewed_registry_provenance_sha256=None,
              clock=time.time):
    receipt = {"schemaVersion": "cityverse.gen263-preflight-result/v1",
               "generation": 263, "observedAt": clock(), "planAvailable": False,
               "rolloutAuthorized": False}
    try:
        store = ReadOnlyGenerationStore(Path(ledger))
        observer = observer or Gen263ReadOnlyObserver(cluster_uid=cluster_uid, clock=clock)
        receipt["journalSchemaAvailable"] = store.journal_schema_available()
        if receipt["journalSchemaAvailable"] and store.migration_state() != "complete":
            raise EvidenceUnavailable("Gen263 migration pending or unknown; operator reconciliation required")
        if store.active_exceptional() is not None:
            raise EvidenceUnavailable("Existing exceptional journal requires independent review")
        service = Gen263ExceptionalRecovery(store, observer, cluster_uid=cluster_uid,
            original_failure_path=original_failure, original_failure_sha256=original_sha256,
            callback_commissioning=callback_commissioning,
            reviewed_pcf_candidate=reviewed_pcf_candidate,
            reviewed_registry_provenance_sha256=reviewed_registry_provenance_sha256,
            clock=clock)
        receipt["plan"] = service.plan()
        if not receipt["journalSchemaAvailable"]:
            planned = receipt.pop("plan")
            receipt["candidatePlan"] = {
                "schemaVersion": "cityverse.gen263-pcf-first-step-candidate/v1",
                "generation": 263, "firstStep": "pcf_rollout",
                "futureGated": ["amf_rollout", "v2x_gnb_rollout"],
                "prePcfState": "unknown", "recoveryMode": "exceptional-state-loss",
                "reviewPlanSha256": planned["planSha256"],
                "initialObservationSha256": planned["initialObservationSha256"],
                "rolloutAuthorized": False}
            raise EvidenceUnavailable("Exceptional journal schema not installed in live ledger")
        receipt["planAvailable"] = True
    except (EvidenceUnavailable, sqlite3.Error, OSError, ValueError, KeyError, TypeError) as error:
        receipt["blocker"] = str(error) if isinstance(error, EvidenceUnavailable) else "Read-only preflight source unavailable"
    if observer is not None and observer.last_receipt is not None:
        receipt["observation"] = observer.last_receipt
    return receipt


def main(argv=None):
    parser = argparse.ArgumentParser(description="Gen263 read-only plan preflight")
    parser.add_argument("--ledger", type=Path, required=True)
    parser.add_argument("--kubeconfig", type=Path, required=True)
    parser.add_argument("--round-ledger", type=Path, required=True)
    parser.add_argument("--policy-inventory", type=Path, required=True)
    parser.add_argument("--policy-quarantine", type=Path, required=True)
    parser.add_argument("--cluster-uid", required=True)
    parser.add_argument("--original-failure", type=Path, required=True)
    parser.add_argument("--original-sha256", required=True)
    parser.add_argument("--callback-commissioning-ledger", type=Path)
    parser.add_argument("--reviewed-pcf-candidate", type=Path)
    parser.add_argument("--reviewed-pcf-provenance-sha256")
    parser.add_argument("--receipt", type=Path, required=True)
    args = parser.parse_args(argv)
    kubeconfig = args.kubeconfig.resolve(strict=True)
    if not kubeconfig.is_file():
        parser.error("Explicit kubeconfig file required")
    candidate = None
    if args.reviewed_pcf_candidate is not None:
        if args.reviewed_pcf_candidate.is_symlink():
            parser.error("Reviewed PCF candidate must be an existing regular file")
        candidate_path = args.reviewed_pcf_candidate.resolve(strict=True)
        if not candidate_path.is_file():
            parser.error("Reviewed PCF candidate must be an existing regular file")
        candidate = json.loads(candidate_path.read_text(encoding="utf-8"))
    def pinned_runner(command, **kwargs):
        env = os.environ.copy()
        env["KUBECONFIG"] = str(kubeconfig)
        return subprocess.run(command, env=env, **kwargs)
    observer = Gen263ReadOnlyObserver(cluster_uid=args.cluster_uid,
        transport=KubectlReadOnlyTransport(pinned_runner),
        pcf_recovery_image_digest=(candidate.get("targetImageDigest")
                                   if isinstance(candidate, dict) else None),
        round_owner=ReadOnlyRoundOwner(args.round_ledger),
        policy_owner=ReadOnlyPolicyOwner(args.policy_inventory, args.policy_quarantine),
        gnb_driver=FreeRanKubeadmDriver(CONTEXT, NAMESPACE, runner=pinned_runner))
    result = preflight(ledger=args.ledger, cluster_uid=args.cluster_uid,
                       original_failure=args.original_failure.resolve(strict=True),
                       original_sha256=args.original_sha256, observer=observer,
                       reviewed_pcf_candidate=candidate,
                       reviewed_registry_provenance_sha256=args.reviewed_pcf_provenance_sha256,
                       callback_commissioning=(ReadOnlyCallbackFirstCommissioning(
                           args.callback_commissioning_ledger.resolve(strict=True))
                           if args.callback_commissioning_ledger else None))
    target = args.receipt.resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("x", encoding="utf-8") as stream:
        json.dump(result, stream, sort_keys=True, indent=2, allow_nan=False)
        stream.write("\n")
    print(json.dumps({"receipt": str(target), "planAvailable": result["planAvailable"],
                      "blocker": result.get("blocker")}, sort_keys=True))
    return 0 if result["planAvailable"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
