"""Read FreeRAN UE registration and probe evidence."""
from __future__ import annotations
SHELL_BATCH_SCRIPT='''set -eu
token=$1
shift
while [ "$#" -gt 0 ]; do
    name=$1
    command=$2
    shift 2
    printf '%s\\n' "$token:begin:$name"
    sh -c "$command"
    printf '\\n%s\\n' "$token:end:$name"
done
'''

PROCESS_PROBE = ['sh', '-c', "readlink /proc/1/exe; awk '{print $22}' /proc/1/stat; cat /proc/sys/kernel/random/boot_id"]

ARGV_PROBE = ['sh', '-c', "tr '\\000' '\\n' < /proc/1/cmdline"]

INTERFACES_PROBE = ['ip', '-j', '-4', 'address', 'show']

from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import ipaddress
import json
import re
import secrets
import shlex
import time
from types import SimpleNamespace
from backend.onprem.core.time_codec import timestamp
from backend.onprem.runtime.ue.kubernetes import KubeadmReadKind


class FreeRanDeviceRanReader:
    """Native gNB HTTP/reciprocal SCTP plus current gNB kernel addresses."""
    def __init__(self,driver):
        from backend.onprem.runtime.sources.cri import configured_gnb_addresses
        self.driver=driver
        self.local_addresses=configured_gnb_addresses(driver)
    def __call__(self,pods):
        return self._read(pods)

    def read_selected(self,pods,gnb_ids):
        if not isinstance(gnb_ids,set) or not gnb_ids or any(not isinstance(v,str) or not v for v in gnb_ids):
            raise EvidenceUnavailable('Exact native serving gNB identities required')
        return self._read(pods,gnb_ids)

    def read_selected_with_health(self,pods,gnb_ids):
        if not isinstance(gnb_ids,set) or not gnb_ids:
            raise EvidenceUnavailable('Exact native serving gNB identities required')
        return self._read(pods,gnb_ids,include_health=True)

    def _read(self,pods,gnb_ids=None,*,include_health=False):
        from backend.onprem.runtime.sources.ran import commissioned_readouts
        from backend.onprem.domain.evidence.identity import _incarnation
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        from backend.onprem.runtime.sources.capture_timing import map_native_reads
        profile=self.driver.device_profile
        if self.driver.backend!='free-ran-ue' or profile.driver!='free-ran-ue':
            raise EvidenceIntegrityFault('FreeRAN device RAN/profile vendor mismatch')
        native=commissioned_readouts(self.driver)
        if gnb_ids is not None and not gnb_ids <= set(native):
            raise EvidenceConflict('Serving gNB is not a current commissioned deployment')
        allowed=set(getattr(profile,'commissioned_gnb_endpoints',()))|{profile.gnb_search_endpoint}
        entries=[dict(proof,gnbId=identifier) for identifier,proof in native.items()
                 if (gnb_ids is None or identifier in gnb_ids) and proof['endpoint'] in allowed]
        def read_entry(entry):
            matches=[p for p in pods if p.get('metadata',{}).get('uid')==entry['podUid']
                     and p.get('metadata',{}).get('name')==entry['podName']]
            if len(matches)!=1:
                raise EvidenceUnavailable('Exact commissioned FreeRAN device gNB missing')
            pod=matches[0]
            uid=_incarnation(pod,entry['container'],self.driver.namespace)
            if tuple(uid)!=tuple(entry['gnbIdentity'][:4]):
                raise EvidenceUnavailable('Current FreeRAN gNB incarnation differs')
            if self.local_addresses is not None:
                output=self.local_addresses.read(pod,entry,deadline=time.monotonic()+remaining_timeout(12))
            else:
                raw=self.driver.read_runner(KubeadmReadKind.NATIVE_PROBE)(['kubectl','--context',self.driver.context,
                    '--namespace',self.driver.namespace,'exec',entry['podName'],'-c',entry['container'],'--',
                    'ip','-j','-4','address','show'],text=True,capture_output=True,timeout=remaining_timeout(12),check=False)
                if raw.returncode or len(raw.stdout.encode())>1024*1024:
                    raise EvidenceUnavailable('Native FreeRAN gNB interface read failed')
                output=raw.stdout
            addresses=sorted({str(ipaddress.IPv4Address(a['local'])) for r in json.loads(output)
                for a in r.get('addr_info',()) if a.get('family')=='inet'
                and not ipaddress.IPv4Address(a['local']).is_loopback})
            if not addresses:
                raise EvidenceUnavailable('FreeRAN native gNB interface unavailable')
            return entry,dict(entry,nativeAddresses=addresses,driverVendor='free-ran-ue',
                sourceRevision=profile.source_revision,imageDigest=profile.image_digest),uid
        captures=map_native_reads(read_entry,tuple(entries))
        closing={p['metadata']['name']:p for p in self.driver.read_pods().get('items',())}
        result={}
        for entry,proof,uid in captures:
            if _incarnation(closing.get(entry['podName'],{}),entry['container'],self.driver.namespace)!=uid:
                raise EvidenceUnavailable('FreeRAN native gNB interface incarnation changed')
            result[entry['gnbId']]=proof
        by_slice={}
        service_ids=sorted({s for proof in native.values() for s in proof['serviceIds']})
        for name in service_ids:
            proofs=[proof for proof in result.values() if name in proof['serviceIds']]
            if proofs:by_slice[name]=dict(proofs[0],spatialReadouts=proofs)
        if not include_health:
            return by_slice
        from backend.onprem.domain.evidence.ue import ran_connected
        health=dict(source='native-ngap-sctp/v2',connected=True,slices={})
        for name in service_ids:
            expected=[identifier for identifier,proof in native.items() if name in proof['serviceIds']]
            proofs=[deepcopy(native[identifier]) for identifier in expected
                    if native[identifier]['endpoint'] in allowed]
            if len(proofs)==len(expected):
                health['slices'][name]=dict(proofs[0],spatialReadouts=proofs,commissionedGnbIds=sorted(expected))
        health['connected']=ran_connected({'ranHealth':health})
        return by_slice,health

"""Independent free-ran-ue Pod TUN and N6 evidence, bound to owned SUPIs."""

from concurrent.futures import as_completed
from threading import Event
import subprocess

from backend.onprem.runtime.sources.cri import ping_command, LocalCriUeReadTransport
from backend.onprem.runtime.sources.capture_timing import diagnosed, stage, failure

PDU_COMPLETE = re.compile(r"\bUE ([0-9]{15}) PDU session establishment complete\b")


class FreeRanTunProber:
    def __init__(self, driver, runner=subprocess.run, *, read_transport=None):
        self.driver, self.runner, self.read_transport = driver, runner, read_transport

    def _run(self, *args, timeout=12):
        result = self.runner(["kubectl", "--context", self.driver.context,
                              "--namespace", self.driver.namespace, *args],
                             text=True, capture_output=True, timeout=timeout, check=False)
        if result.returncode or len(result.stdout.encode()) > 4 * 1024 * 1024:
            raise EvidenceUnavailable("Free-RAN UE probe command failed or exceeded output bound")
        return result.stdout

    @diagnosed('ue_tun')
    def probe_pod(self, pod: dict, requests: list[dict], *, cancel: Event,
                  deadline: float, fanout: int = 64):
        if not 1 <= fanout <= 64 or not 1 <= len(requests) <= 250:
            raise EvidenceIntegrityFault("Invalid UE probe batch")
        meta = pod.get("metadata", {})
        name, uid = meta.get("name"), meta.get("uid")
        labels = meta.get("labels", {})
        stage('input_owner', deadline=deadline, requestedCount=len(requests))
        if (not isinstance(name, str) or not isinstance(uid, str) or not uid
                or labels.get("cityverse.io/managed-by") != "onprem-ue-controller"
                or not re.fullmatch(r"[1-9][0-9]*", labels.get("cityverse.io/generation", ""))
                or meta.get("deletionTimestamp") or pod.get("status", {}).get("phase") != "Running"):
            raise EvidenceUnavailable("Free-RAN UE Pod ownership unavailable")
        try:
            owned = json.loads(meta.get("annotations", {}).get("cityverse.io/supis", "[]"))
        except (TypeError, ValueError) as error:
            failure(error)
            raise EvidenceIntegrityFault("Owned SUPI annotation malformed") from None
        if (not isinstance(owned, list) or not 1 <= len(owned) <= 250
                or len(set(owned)) != len(owned)
                or any(not isinstance(s, str) or not re.fullmatch(r"imsi-[0-9]{15}", s)
                       for s in owned)):
            raise EvidenceIntegrityFault("Owned SUPI list malformed")
        if any(not isinstance(row, dict) for row in requests):
            raise EvidenceIntegrityFault("Probe request malformed")
        requested = {row.get("supi") for row in requests}
        if len(requested) != len(requests) or not requested.issubset(owned):
            raise EvidenceConflict("Probe request does not match owned SUPIs")
        if cancel.is_set() or time.monotonic() >= deadline:
            raise EvidenceUnavailable("Free-RAN UE probe cancelled")
        def remaining(maximum):
            budget = deadline-time.monotonic()
            if cancel.is_set() or budget <= 0:
                raise EvidenceUnavailable("Free-RAN UE probe cancelled")
            return min(maximum, budget)
        stage('logs_read', generation=int(labels['cityverse.io/generation']))
        started = time.time()
        budget = remaining(30)
        logs = (self.read_transport.execute('logs', pod, timeout=budget) if self.read_transport else
                self._run("logs", name, "-c", "ue", timeout=budget))
        stage('logs_validate')
        completed = ["imsi-" + value for value in PDU_COMPLETE.findall(logs)]
        if any(completed.count(supi) != 1 for supi in requested):
            raise EvidenceUnavailable("Per-SUPI UE PDU completion log missing or duplicated")
        stage('addresses_read')
        budget = remaining(12)
        raw = (self.read_transport.execute('addresses', pod, timeout=budget) if self.read_transport else
               self._run("exec", name, "-c", "ue", "--", "ip", "-j", "addr", "show", timeout=budget))
        stage('addresses_decode')
        try:
            addresses = json.loads(raw)
        except (TypeError, ValueError) as error:
            failure(error)
            raise EvidenceIntegrityFault("UE interface readback malformed") from None
        if not isinstance(addresses, list):
            raise EvidenceIntegrityFault("UE interface readback malformed")
        stage('binding_match')
        bindings = {}
        for row in requests:
            try:
                supi, smf, endpoint = row["supi"], row["smf"], row["endpoint"]
            except KeyError:
                raise EvidenceIntegrityFault("Probe request malformed") from None
            if not isinstance(smf, dict):
                raise EvidenceIntegrityFault("Native SMF session malformed")
            if smf.get("established") is not True or not isinstance(smf.get("sessionId"), str) or not smf["sessionId"].isdigit():
                raise EvidenceUnavailable("Native SMF session not established")
            try:
                ipaddress.IPv4Address(smf["ip"])
                ipaddress.IPv4Address(endpoint)
            except (KeyError, TypeError, ValueError):
                raise EvidenceIntegrityFault("Native SMF or N6 IPv4 address malformed") from None
            interface = "ueTun" + str(owned.index(supi))
            matches = [item for item in addresses if item.get("ifname") == interface
                       and any(addr.get("local") == smf["ip"] for addr in item.get("addr_info", []))]
            if len(matches) != 1:
                raise EvidenceConflict("Free-RAN UE TUN/IP does not match owned SUPI and native SMF")
            bindings[supi] = (interface, smf, endpoint)
        stage('ping_read')
        budget = remaining(12)
        output = (self.read_transport.execute('ping', pod, bindings=bindings, fanout=fanout, timeout=budget)
                  if self.read_transport else self._run("exec", name, "-c", "ue", "--",
                                                       *ping_command(bindings, fanout), timeout=budget))
        stage('ping_decode')
        outcomes = {}
        for line in output.splitlines():
            fields = line.split("\t")
            if (len(fields) != 3 or fields[0] in outcomes or fields[0] not in bindings
                    or fields[1] != bindings[fields[0]][0] or fields[2] not in {"0", "1"}):
                raise EvidenceIntegrityFault("Free-RAN UE ping readback malformed")
            outcomes[fields[0]] = fields[2] == "0"
        stage('population_check', returnedCount=len(outcomes))
        if set(outcomes) != requested or cancel.is_set() or time.monotonic() >= deadline:
            raise EvidenceUnavailable("Free-RAN UE ping readback incomplete or expired")
        read_pod = getattr(self.driver, 'read_pod', None)
        stage('pod_postflight')
        if self.read_transport is not None and type(self.read_transport) is LocalCriUeReadTransport:
            after = self.read_transport._pod(name, deadline=deadline)
        else:
            # Legacy/custom adapters keep their existing identity check; only
            # the trusted local port promises deadline propagation.
            after = (read_pod(name) if callable(read_pod) else
                     self.driver.kubectl("get", "pod", name, "-o", "json"))
        if cancel.is_set() or time.monotonic() >= deadline:
            raise EvidenceUnavailable("Free-RAN UE ping readback incomplete or expired")
        if (after.get("metadata", {}).get("uid") != uid
                or after.get("metadata", {}).get("annotations", {}).get("cityverse.io/supis")
                   != meta.get("annotations", {}).get("cityverse.io/supis")
                or after.get("metadata", {}).get("deletionTimestamp")):
            raise EvidenceUnavailable("Free-RAN UE Pod changed during probe")
        # Preserve the earliest capture time; never make a slow probe appear
        # fresher by stamping it only after all subprocesses return.
        observed = timestamp(started)
        result = []
        for supi, (interface, smf, endpoint) in bindings.items():
            common = {"podUid": uid, "sessionId": smf["sessionId"], "observedAt": observed}
            success = outcomes[supi]
            result.append({"supi": supi, "generation": int(labels["cityverse.io/generation"]),
                           "ue": {**common, "running": True, "tun": interface, "ip": smf["ip"]},
                           "traffic": {**common, "success": success, "interface": interface,
                                       "sourceIp": smf["ip"], "endpoint": endpoint,
                                       "transmitted": 1, "received": int(success)}})
        return result

    @diagnosed('ue_tun')
    def probe_many(self, batches, *, cancel: Event | None = None,
                   deadline: float | None = None, workers: int = 8):
        if not 1 <= workers <= 16:
            raise ValueError("Probe worker limit must be between 1 and 16")
        cancel = cancel or Event()
        deadline = deadline or time.monotonic() + 12
        stage('batch_wait', deadline=deadline)
        result = []
        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = [executor.submit(self.probe_pod, pod, rows, cancel=cancel, deadline=deadline)
                       for pod, rows in batches if rows]
            try:
                for future in as_completed(futures, timeout=max(0.01, deadline - time.monotonic())):
                    result.extend(future.result())
            except Exception as error:
                cancel.set()
                for future in futures:
                    future.cancel()
                if isinstance(error, (EvidenceConflict, EvidenceIntegrityFault)):
                    raise
                raise EvidenceUnavailable("Free-RAN UE batched probe failed") from None
        return result


def read_device_probes(observer,pod,probes,*,timeout=10):
    """Pinned FRU has shell/ip/ping, with one host-owned capture deadline."""
    from backend.onprem.runtime.scenarios.engine import remaining_timeout
    observer._native_checkpoint()
    deadline=time.monotonic()+remaining_timeout(timeout)
    names=[name for name,_ in probes]
    if (not 0<timeout<=10 or not names or len(names)>32 or len(set(names))!=len(names)
            or any(not isinstance(n,str) or not re.fullmatch(r'[A-Za-z][A-Za-z0-9_-]{0,63}',n) for n in names)):
        raise EvidenceIntegrityFault('Invalid FreeRAN native probe batch')
    token='cityverse-fru-'+secrets.token_hex(16)
    arguments=[]
    for name,argv in probes:
        if not argv or any(not isinstance(a,str) or '\x00' in a for a in argv):raise EvidenceIntegrityFault('Invalid FreeRAN native probe argv')
        arguments.extend((name,shlex.join(argv)))
    remaining=deadline-time.monotonic()
    if remaining<=0:raise EvidenceUnavailable('FreeRAN native probe deadline')
    transport = getattr(observer, 'device_read_transport', None)
    if transport is not None:
        output = transport.execute('device', observer.driver.read_pod(pod),
            timeout=min(remaining,remaining_timeout(timeout)), bindings=dict(token=token, probes=probes))
        result = SimpleNamespace(returncode=0, stdout=output)
    else:
        result=observer.driver.read_runner(KubeadmReadKind.NATIVE_PROBE)([
            'kubectl','--context',observer.driver.context,'--namespace',observer.driver.namespace,
            'exec',pod,'-c','ue','--','sh','-c',SHELL_BATCH_SCRIPT,'cityverse-fru-probe-batch',token,*arguments],
            text=True,capture_output=True,timeout=remaining,check=False)
    observer._native_checkpoint()
    if (result.returncode or not isinstance(result.stdout,str) or len(result.stdout.encode())>1048576
            or time.monotonic()>deadline):raise EvidenceUnavailable('FreeRAN native probe failed, oversized or late')
    rest=result.stdout;outputs={}
    for name in names:
        begin=token+':begin:'+name+'\n';end='\n'+token+':end:'+name+'\n'
        if not rest.startswith(begin):raise EvidenceIntegrityFault('FreeRAN native probe frame missing or reordered')
        value,marker,rest=rest[len(begin):].partition(end)
        if not marker or len(value.encode())>65536:raise EvidenceIntegrityFault('FreeRAN native probe frame incomplete or oversized')
        outputs[name]=value
    if rest:raise EvidenceIntegrityFault('Unexpected FreeRAN native probe frame suffix')
    return outputs



def execute_device_probe(observer,pod,*args):
    from backend.onprem.runtime.ue.kubernetes import KubeadmReadKind
    from backend.onprem.runtime.scenarios.engine import remaining_timeout
    observer._native_checkpoint()
    result=observer.driver.read_runner(KubeadmReadKind.NATIVE_PROBE)(['kubectl','--context',observer.driver.context,'--namespace',observer.driver.namespace,
        'exec',pod,'-c','ue','--',*args],text=True,capture_output=True,timeout=remaining_timeout(12),check=False)
    observer._native_checkpoint()
    if result.returncode or len(result.stdout.encode())>1024*1024:
        raise EvidenceUnavailable('Native device read or connectivity probe failed')
    return result.stdout
