"""In-process native evidence coordinator for the on-prem controller.

Reads NF OAM, fresh gtp5g sidecar dumps, Kubernetes UID/ownership, MongoDB
subscriptions and actual UE namespace probes. No browser-supplied evidence and
no fabricated registration/tunnel/session counters.
"""
from __future__ import annotations

from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import re
import subprocess
from threading import Event
import time
from urllib.request import urlopen

from backend.onprem_kubeadm import KubeadmDriver, LABEL
from backend.onprem_oam import NativeOamAdapter
from backend.onprem_probe import TunProber
from backend.onprem_subscribers import credentials
from backend.onprem_ue import BASE_IMSI, ENDPOINTS, EvidenceUnavailable, SLICES, seconds, timestamp


class NativeSubscriberReader:
    """Four bulk reads of UDR collections; keys never leave this object.

    Schema follows free5gc/webconsole backend/WebUI api_webui.go and
    utils.go WebAuthSubToModels (encPermanentKey / encOpcKey).
    """
    def __init__(self, database, groups):
        self.database, self.groups = database, groups

    def collect(self):
        expected = {f"imsi-{BASE_IMSI + index}": index for index in range(1000)}
        query = {"ueId": {"$in": list(expected)}}
        names = {"auth": "subscriptionData.authenticationData.authenticationSubscription",
                 "am": "subscriptionData.provisionedData.amData", "sm": "subscriptionData.provisionedData.smData",
                 "smf": "subscriptionData.provisionedData.smfSelectionSubscriptionData"}
        # Every subscriber is still read on every pass. Exclude large, unused
        # profile fields and live AKA sequence material from this observer.
        fields = {"auth": ("encPermanentKey", "encOpcKey", "authenticationMethod"),
                  "am": ("servingPlmnId", "nssai.singleNssais"),
                  "sm": ("servingPlmnId", "singleNssai", "dnnConfigurations.internet"),
                  "smf": ("servingPlmnId", "subscribedSnssaiInfos")}
        tables = {}
        for key, name in names.items():
            projection = {"_id": 0, "ueId": 1, **{field: 1 for field in fields[key]}}
            rows = list(self.database[name].find(query, projection).max_time_ms(3000))
            table = defaultdict(list)
            for row in rows:
                table[row["ueId"]].append(row)
            tables[key] = table
        snssais = {(item["sst"], item["sd"]) for item in SLICES.values()}
        for supi, index in expected.items():
            if any(len(tables[key][supi]) != 1 for key in ("auth", "am", "smf")) or len(tables["sm"][supi]) != 4:
                raise EvidenceUnavailable("Subscriber pool lacks unique complete four-slice records")
            auth, am, smf = (tables[key][supi][0] for key in ("auth", "am", "smf"))
            group = self.groups[index // 250]
            if (auth.get("encPermanentKey", "").lower() != group["key"].lower()
                    or auth.get("encOpcKey", "").lower() != group["opc"].lower()
                    or auth.get("authenticationMethod") != "5G_AKA"):
                raise EvidenceUnavailable("Subscriber credential verification failed")
            if am.get("servingPlmnId") != "20893" or {(item["sst"], item["sd"]) for item in am.get("nssai", {}).get("singleNssais", [])} != snssais:
                raise EvidenceUnavailable("Subscriber allowed slices do not match")
            sessions = tables["sm"][supi]
            if {(item["singleNssai"]["sst"], item["singleNssai"]["sd"]) for item in sessions} != snssais or any(
                    item.get("servingPlmnId") != "20893" or "internet" not in item.get("dnnConfigurations", {}) for item in sessions):
                raise EvidenceUnavailable("Subscriber session slice/DNN verification failed")
            selected = smf.get("subscribedSnssaiInfos", {})
            if smf.get("servingPlmnId") != "20893" or any(
                    not any(item.get("dnn") == "internet" for item in selected.get(f"{sst:02d}{sd}", {}).get("dnnInfos", [])) for sst, sd in snssais):
                raise EvidenceUnavailable("Subscriber SMF selection verification failed")
        return {"verifiedCount": 1000, "credentialsMatched": True, "observedAt": timestamp()}


class NativeCollector:
    def __init__(self, store, driver, native, subscribers, upf_urls, *, prober=None, fetch=None, runner=subprocess.run):
        if set(upf_urls) != set(SLICES):
            raise ValueError("Exactly four native UPF evidence URLs are required")
        self.store, self.driver, self.native, self.subscribers = store, driver, native, subscribers
        self.upf_urls, self.prober = upf_urls, prober or TunProber(driver)
        self.fetch, self.runner = fetch or self._fetch, runner

    @staticmethod
    def _fetch(url):
        with urlopen(url, timeout=5) as response:
            return json.load(response)

    def _upf(self, name):
        data = self.fetch(self.upf_urls[name].rstrip("/") + "/v1/upf-state")
        if (not isinstance(data, dict) or data.get("schemaVersion") != "cityverse.upf/v1"
                or data.get("available") is not True or data.get("upf") != f"upf-{name}"
                or data.get("source") != "gtp5g-netlink"
                or data.get("errors") != [] or not data.get("epoch")
                or not isinstance(data.get("sessions"), list) or not isinstance(data.get("residuals"), list)):
            raise EvidenceUnavailable("Native UPF evidence unavailable or incompatible")
        if not -1 <= time.time() - seconds(data.get("observedAt")) <= 15:
            raise EvidenceUnavailable("Native UPF dump is stale")
        return data

    def _gnb(self, pods):
        def collect_one(name):
            matches = [pod for pod in pods if pod.get("metadata", {}).get("labels", {}).get("cityverse.io/component") == "gnb"
                       and pod["metadata"]["labels"].get("cityverse.io/slice") == name]
            if len(matches) != 1:
                return name, {"ngapAssociated": False, "observedAt": timestamp()}
            pod = matches[0]
            command = ["kubectl", "--context", self.driver.context, "--namespace", self.driver.namespace,
                       "exec", pod["metadata"]["name"], "-c", f"gnb-{name}", "--", "sh", "-c",
                       'set -eu; node=$(/ueransim/nr-cli --dump); test "$(printf "%s\\n" "$node" | wc -l)" -eq 1; /ueransim/nr-cli "$node" --exec status']
            observed = self.runner(command, text=True, capture_output=True, timeout=5, check=False)
            return name, {"ngapAssociated": observed.returncode == 0 and bool(re.fullmatch(r"\s*is-ngap-up:\s*true\s*", observed.stdout)),
                          "observedAt": timestamp(), "podUid": pod["metadata"]["uid"]}
        # Four independent gNB reads share one bounded time window, rather
        # than serial subprocess startup consuming the entire snapshot budget.
        with ThreadPoolExecutor(max_workers=4) as executor:
            return dict(executor.map(collect_one, SLICES))

    def observe(self, generation):
        return self._observe(generation, release_only=False)

    def _nas_states(self, pods, generation, cancel, deadline):
        """All owned NAS nodes, including those without SMF; unknown is not health."""
        def one(pod):
            meta = pod['metadata']
            if (cancel.is_set() or time.monotonic() >= deadline
                    or meta.get('deletionTimestamp') or pod.get('status', {}).get('phase') != 'Running'
                    or meta.get('labels', {}).get('cityverse.io/generation') != str(generation)):
                return {}
            observed = timestamp()  # Original capture start, never renewed.
            try:
                fresh = self.driver.kubectl('get', 'pod', meta['name'], '-o', 'json')
                current = fresh.get('metadata', {})
                if (current.get('uid') != meta.get('uid') or not meta.get('uid')
                        or current.get('labels', {}).get('cityverse.io/managed-by') != 'onprem-ue-controller'
                        or current.get('labels', {}).get('cityverse.io/generation') != str(generation)
                        or current.get('annotations', {}).get('cityverse.io/supis') != meta.get('annotations', {}).get('cityverse.io/supis')
                        or current.get('deletionTimestamp') or fresh.get('status', {}).get('phase') != 'Running'):
                    return {}
                supis = json.loads(meta['annotations']['cityverse.io/supis'])
                if (not isinstance(supis, list) or not 1 <= len(supis) <= 250
                        or len(set(supis)) != len(supis)
                        or any(not isinstance(supi, str) or not re.fullmatch(r'imsi-[0-9]{15}', supi) for supi in supis)):
                    return {}
                states = self.driver.ue_states(meta['name'], supis)
                after = self.driver.kubectl('get', 'pod', meta['name'], '-o', 'json').get('metadata', {})
                if (after.get('uid') != meta['uid']
                        or after.get('labels', {}).get('cityverse.io/managed-by') != 'onprem-ue-controller'
                        or after.get('labels', {}).get('cityverse.io/generation') != str(generation)
                        or after.get('annotations', {}).get('cityverse.io/supis') != meta['annotations']['cityverse.io/supis']
                        or after.get('deletionTimestamp')):
                    return {}
                if set(states) != set(supis) or cancel.is_set() or time.monotonic() >= deadline:
                    return {}
                output = {}
                for supi, state in states.items():
                    values = [state.get(key) for key in ('rm-state', 'mm-state', '5u-state')]
                    if any(not isinstance(value, str) or len(value) > 80 for value in values):
                        continue
                    output[supi] = dict(source='owned-ueransim-nr-cli-status', podUid=meta['uid'],
                        supi=supi, generation=generation, observedAt=observed,
                        rmState=values[0], mmState=values[1], updateState=values[2])
                return output
            except Exception:
                return {}  # Raw CLI/errors never leave this boundary.
        with ThreadPoolExecutor(max_workers=4) as executor:
            results = list(executor.map(one, pods))
        return {supi: state for result in results for supi, state in result.items()}

    def observe_release(self, generation):
        """Native release proof cannot depend on already-disabled UE traffic.

        Keep OAM, kernel residuals and generation/Pod UID fencing unchanged;
        mark traffic unavailable so this snapshot cannot prove establishment.
        """
        return self._observe(generation, release_only=True)

    def _observe(self, generation, *, release_only):
        current = self.store.current()
        if current is None and generation == 0:
            current = {"generation": 0, "allocation": []}
        if current is None or current["generation"] != generation:
            raise EvidenceUnavailable("No matching durable generation")
        cancel = Event()
        deadline = time.monotonic() + 12
        started = timestamp()
        phase = "native_sources"
        try:
            with ThreadPoolExecutor(max_workers=8) as executor:
                native_future = executor.submit(self.native.collect, cancel=cancel, deadline=deadline)
                subscriber_future = None if release_only else executor.submit(self.subscribers.collect)
                upf_futures = {name: executor.submit(self._upf, name) for name in SLICES}
                pod_future = executor.submit(self.driver.kubectl, "get", "pods", "-o", "json")
                phase = "kubernetes_pods"
                pods = pod_future.result()["items"]
                gnb_future = None if release_only else executor.submit(self._gnb, pods)
                phase = "native_oam"
                native = native_future.result()
                phase = "subscriber_pool"
                subscribers = subscriber_future.result() if subscriber_future else {}
                dumps = {}
                for name, future in upf_futures.items():
                    phase = f"native_upf_{name}"
                    dumps[name] = future.result()
                phase = "gnb_ngap"
                gnb = gnb_future.result() if gnb_future else {}
            if not release_only and generation == 0 and not all(item.get("ngapAssociated") is True for item in gnb.values()):
                raise EvidenceUnavailable("Native bootstrap awaits all four gNB NGAP associations")
            if time.monotonic() >= deadline:
                raise EvidenceUnavailable("Native source snapshot exceeded freshness deadline")
            owned = {}
            phase = "pod_ownership"
            for pod in pods:
                meta = pod.get("metadata", {})
                if meta.get("labels", {}).get("cityverse.io/managed-by") != "onprem-ue-controller":
                    continue
                pod_supis = json.loads(meta.get("annotations", {}).get("cityverse.io/supis", "[]"))
                if not isinstance(pod_supis, list) or not 1 <= len(pod_supis) <= 250 or any(not isinstance(supi, str) or not re.fullmatch(r"imsi-[0-9]{15}", supi) for supi in pod_supis):
                    raise EvidenceUnavailable("Owned UE Pod has malformed SUPI allocation")
                for supi in pod_supis:
                    if supi in owned:
                        raise EvidenceUnavailable("A SUPI is owned by multiple UE Pods")
                    owned[supi] = pod
            rows = {row["supi"]: dict(row) for row in native["ues"]}
            phase = "source_join"
            if len(rows) != len(native["ues"]):
                raise EvidenceUnavailable("Duplicate native OAM identity")
            sessions = {}
            residual = []
            for name, dump in dumps.items():
                for session in dump["sessions"]:
                    ip = session["ip"]
                    if ip in sessions or session.get("upf") != f"upf-{name}":
                        raise EvidenceUnavailable("Duplicate or incorrectly attributed UPF PDU IP")
                    sessions[ip] = session
                residual.extend(dump["residuals"])
            batches = defaultdict(list)
            allocated = {item["supi"]: item["slice"] for item in current["allocation"]}
            matched_ips = set()
            for supi in set(rows) | set(owned):
                row = rows.setdefault(supi, {"supi": supi})
                pod = owned.get(supi)
                row["generation"] = int(pod["metadata"]["labels"]["cityverse.io/generation"]) if pod else -1
                smf = row.get("smf", {})
                upf = sessions.get(smf.get("ip"))
                if upf and smf.get("sessionId"):
                    matched_ips.add(smf["ip"])
                    row["upf"] = {**upf, "sessionId": smf["sessionId"]}
                    smf["upf"] = upf["upf"]
                if pod and smf.get("established") is True and supi in allocated:
                    batches[pod["metadata"]["name"]].append({"supi": supi, "smf": smf, "endpoint": ENDPOINTS[allocated[supi]]})
            pod_by_name = {pod["metadata"]["name"]: pod for pod in owned.values()}
            phase = "ue_tun_probes"
            with ThreadPoolExecutor(max_workers=2) as executor:
                nas_future = None if release_only else executor.submit(self._nas_states, list(pod_by_name.values()), generation, cancel, deadline)
                probed = [] if release_only else self.prober.probe_many([(pod_by_name[name], group) for name, group in batches.items()], cancel=cancel, deadline=deadline)
                nas_states = nas_future.result() if nas_future else {}
            for probe in probed:
                rows[probe["supi"]].update(probe)
            for supi, state in nas_states.items():
                rows[supi]['nas'] = state
                rows[supi]['ownedPodUid'] = owned[supi]['metadata']['uid']
            # Preserve every unresolved kernel context even without a SUPI;
            # verifier treats these as residual runtime identities, blocking zero.
            for index, state in enumerate([*residual, *(value for ip, value in sessions.items() if ip not in matched_ips)]):
                key = f"residual-upf-{index}"
                rows[key] = {"supi": key, "generation": -1, "upf": state}
            latest = self.store.current()
            phase = "generation_uid_recheck"
            current_pods = self.driver.kubectl("get", "pods", "-l", LABEL, "-o", "json")["items"]
            current_uids = {pod["metadata"]["name"]: pod["metadata"]["uid"] for pod in current_pods}
            original_uids = {pod["metadata"]["name"]: pod["metadata"]["uid"] for pod in pods if pod.get("metadata", {}).get("labels", {}).get("cityverse.io/managed-by") == "onprem-ue-controller"}
            latest_generation = latest["generation"] if latest else 0
            if latest_generation != generation or current_uids != original_uids:
                cancel.set()
                raise EvidenceUnavailable("Generation or Pod UID changed during observation")
            if time.monotonic() >= deadline:
                raise EvidenceUnavailable("Native evidence snapshot exceeded freshness deadline")
            sources = dict(native["sources"])
            sources.update({"upf": {"available": True, "source": "gtp5g-netlink:four-upf", "epoch": json.dumps({name: dump["epoch"] for name, dump in dumps.items()}, sort_keys=True), "observedAt": min(dump["observedAt"] for dump in dumps.values())},
                            "ue": {"available": True, "source": "kubernetes-uid:ueransim-nr-cli", "observedAt": started},
                            "traffic": {"available": not release_only, "source": "not-collected:release-only" if release_only else "ue-tun:icmp-request-reply", "observedAt": started}})
            return {"schemaVersion": "cityverse.evidence/v1", "generation": generation, "observedAt": started,
                    "sources": sources, "ues": list(rows.values()), "gnb": gnb, "subscriberPool": subscribers}
        except Exception as exc:
            cancel.set()
            # Only a fixed phase and exception class cross the API boundary;
            # raw database/HTTP errors can contain credentials or private URLs.
            raise EvidenceUnavailable(f"Native evidence unavailable: phase={phase}; errorType={type(exc).__name__}") from None


def configured_native_collector(store, driver=None):
    if os.environ.get("CITYVERSE_ONPREM_EVIDENCE_MODE") != "native":
        return None
    from pymongo import MongoClient
    driver = driver or KubeadmDriver(os.environ.get("CITYVERSE_ONPREM_KUBE_CONTEXT", ""), os.environ.get("CITYVERSE_ONPREM_NAMESPACE", "free5gc-onprem"))
    mongo = MongoClient(os.environ["CITYVERSE_ONPREM_MONGO_URI"], serverSelectionTimeoutMS=3000, connectTimeoutMS=3000, socketTimeoutMS=3000)
    reader = NativeSubscriberReader(mongo[os.environ.get("CITYVERSE_ONPREM_MONGO_DATABASE", "free5gc")], credentials(Path(os.environ["CITYVERSE_ONPREM_CREDENTIALS_FILE"])))
    native = NativeOamAdapter(os.environ["CITYVERSE_ONPREM_AMF_OAM_URL"], os.environ["CITYVERSE_ONPREM_SMF_OAM_URL"], os.environ.get("CITYVERSE_ONPREM_OAM_TOKEN", ""), reference_db=store.path.with_suffix(".oam.sqlite3"))
    urls = json.loads(os.environ.get("CITYVERSE_ONPREM_UPF_EVIDENCE_URLS", "{}"))
    if not urls:
        urls = {name: f"http://upf-{name}-evidence.{driver.namespace}.svc:9081" for name in SLICES}
    return NativeCollector(store, driver, native, reader, urls)
