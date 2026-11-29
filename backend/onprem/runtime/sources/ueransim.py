"""Actual UE-network-namespace probes; no backend-generated latency/bytes."""
from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceError, EvidenceIntegrityFault, EvidenceUnavailable

from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS, EVIDENCE_WINDOW, FUTURE_SKEW_SECONDS, UE_UPF_FUTURE_SKEW_SECONDS, is_fresh
import ipaddress
import base64
import re
import subprocess
import json
import shlex
import time
import yaml
from concurrent.futures import ThreadPoolExecutor, as_completed
from threading import Event

from backend.onprem.runtime.ue.kubernetes import KubeadmDriver
from backend.onprem.core.time_codec import timestamp


def fresh_probe_epoch(observed: float, started: float, now: float) -> bool:
    """Bound cross-host skew without accepting stale UE probe timestamps."""
    return (started - FUTURE_SKEW_SECONDS <= observed <= now + UE_UPF_FUTURE_SKEW_SECONDS
            and now - observed <= EVIDENCE_MAX_AGE_SECONDS)


class TunProber:
    def __init__(self, driver: KubeadmDriver, runner=subprocess.run):
        self.driver, self.runner = driver, runner

    def _exec(self, pod, *command):
        result = self.runner(["kubectl", "--context", self.driver.context, "--namespace", self.driver.namespace,
                              "exec", pod, "-c", "ue", "--", *command],
                             text=True, capture_output=True, timeout=10, check=False)
        if result.returncode:
            raise EvidenceUnavailable("UE namespace probe command failed")
        return result.stdout

    def probe(self, pod: dict, supi: str, smf: dict, endpoint: str):
        import json
        if smf.get("established") is not True or not smf.get("sessionId"):
            raise EvidenceUnavailable("PDU session must be established before probing")
        ipaddress.IPv4Address(endpoint)  # fixed operator-configured N6 endpoint, no command flags
        ipaddress.IPv4Address(smf["ip"])
        metadata = pod["metadata"]
        name = metadata["name"]
        if metadata.get("labels", {}).get("cityverse.io/managed-by") != "onprem-ue-controller":
            raise EvidenceConflict("Probe target is not an owned UE pod")
        if supi not in json.loads(metadata.get("annotations", {}).get("cityverse.io/supis", "[]")):
            raise EvidenceConflict("SUPI does not belong to the target pod")
        # nr-cli enumerates actual UE nodes; annotation alone is not proof.
        nodes = self._exec(name, "/ueransim/nr-cli", "--dump")
        if supi not in nodes.split():
            raise EvidenceUnavailable("UERANSIM node is not running for the requested SUPI")
        addresses = json.loads(self._exec(name, "ip", "-j", "addr", "show"))
        interfaces = [item["ifname"] for item in addresses
                      if re.fullmatch(r"uesimtun[0-9]+", item.get("ifname", ""))
                      and any(addr.get("local") == smf["ip"] for addr in item.get("addr_info", []))]
        if len(interfaces) != 1:
            raise EvidenceUnavailable("PDU IP does not identify exactly one UE TUN interface")
        interface = interfaces[0]
        output = self._exec(name, "env", "LC_ALL=C", "ping", "-n", "-I", interface, "-c", "1", "-W", "2", endpoint)
        received = re.search(r"1 packets transmitted,\s*1 (?:packets )?received", output)
        if not received:
            raise EvidenceUnavailable("UE TUN probe did not receive a reply")
        common = {"podUid": metadata["uid"], "sessionId": smf["sessionId"], "observedAt": timestamp()}
        return {"ue": {**common, "running": True, "tun": interface, "ip": smf["ip"]},
                "traffic": {**common, "success": True, "interface": interface, "sourceIp": smf["ip"],
                            "endpoint": endpoint, "transmitted": 1, "received": 1}}

    def probe_pod(self, pod: dict, requests: list[dict], *, cancel: Event, deadline: float, fanout: int = 64):
        """Two exec calls per Pod, irrespective of its (at most 250) UE count.

        Inspect actual nr-cli nodes and interfaces once. Ping processes are
        bounded inside the UE namespace; only their actual exit results count.
        No Python/jq installation is assumed in the upstream UERANSIM image.
        """
        if not 1 <= fanout <= 64 or not 0 < len(requests) <= 250:
            raise EvidenceIntegrityFault("Invalid UE probe batch")
        metadata = pod["metadata"]
        name, uid = metadata["name"], metadata["uid"]
        labels = metadata.get("labels", {})
        if labels.get("cityverse.io/managed-by") != "onprem-ue-controller" or not isinstance(uid, str) or not uid:
            raise EvidenceUnavailable("Probe Pod ownership is unavailable")
        generation = int(labels["cityverse.io/generation"])
        owned = json.loads(metadata.get("annotations", {}).get("cityverse.io/supis", "[]"))
        if len(set(owned)) != len(owned):
            raise EvidenceIntegrityFault("Duplicate Pod SUPI ownership")
        started = time.time()

        def execute(script):
            if cancel.is_set() or time.monotonic() >= deadline:
                raise EvidenceUnavailable("Probe generation cancelled or timed out")
            remaining = max(0.01, min(12, deadline - time.monotonic()))
            result = self.runner(["kubectl", "--context", self.driver.context, "--namespace", self.driver.namespace,
                                  "exec", name, "-c", "ue", "--", "sh", "-c", script],
                                 text=True, capture_output=True, timeout=remaining, check=False)
            if cancel.is_set() or time.monotonic() >= deadline or result.returncode:
                raise EvidenceUnavailable("Batched UE probe cancelled, failed or timed out")
            return result.stdout

        discovery_commands = ["set -eu", "/ueransim/nr-cli --dump", "printf '\\n__CITYVERSE_ADDR__\\n'", "ip -j addr show", "printf '\\n__CITYVERSE_SESSIONS__\\n'"]
        for index, request in enumerate(requests):
            supi = request["supi"]
            if not isinstance(supi, str) or not re.fullmatch(r"imsi-[0-9]{15}", supi):
                raise EvidenceIntegrityFault("Invalid requested SUPI")
            discovery_commands.append(f"(value=$(/ueransim/nr-cli {shlex.quote(supi)} --exec ps-list); printf '%s\\t%s\\n' {shlex.quote(supi)} \"$(printf '%s' \"$value\" | base64 | tr -d '\\n')\") &")
            if (index + 1) % 32 == 0:
                discovery_commands.append("wait")
        discovery_commands.append("wait")
        discovery_commands.append("printf '\n__CITYVERSE_PINGS__\n'")
        for index, request in enumerate(requests):
            supi, ip, endpoint = request["supi"], request["smf"]["ip"], request["endpoint"]
            ipaddress.IPv4Address(ip)
            ipaddress.IPv4Address(endpoint)
            lookup = f"ip -o -4 addr show | awk '$4 ~ /^{re.escape(ip)}\\// {{print $2}}'"
            discovery_commands.append(
                f"(interface=$({lookup}); if [ -n \"$interface\" ] && "
                f"ping -n -I \"$interface\" -c 1 -W 2 {shlex.quote(endpoint)} >/dev/null 2>&1; "
                "then code=0; else code=1; fi; "
                f"printf '%s\\t%s\\t%s\\t%s\\n' {shlex.quote(supi)} \"$interface\" \"$code\" \"$(date +%s)\") &")
            if (index + 1) % fanout == 0:
                discovery_commands.append("wait")
        discovery_commands.append("wait")
        discovery = execute("\n".join(discovery_commands))
        parts = discovery.split("\n__CITYVERSE_ADDR__\n")
        if len(parts) != 2:
            raise EvidenceIntegrityFault("Invalid UE discovery response")
        nodes = parts[0].split()
        if len(nodes) != len(set(nodes)) or any(node not in owned for node in nodes):
            raise EvidenceIntegrityFault("Unexpected or duplicate UERANSIM node in owned Pod")
        tail = parts[1].split("\n__CITYVERSE_SESSIONS__\n")
        if len(tail) != 2:
            raise EvidenceUnavailable("Missing per-SUPI session discovery")
        addresses = json.loads(tail[0])
        session_and_ping = tail[1].split("\n__CITYVERSE_PINGS__\n")
        if len(session_and_ping) != 2:
            raise EvidenceUnavailable("Missing per-SUPI TUN probe response")
        ue_sessions = {}
        for line in session_and_ping[0].splitlines():
            record = line.split("\t")
            if len(record) != 2 or record[0] in ue_sessions:
                raise EvidenceIntegrityFault("Duplicate or malformed UE session response")
            ue_sessions[record[0]] = yaml.safe_load(base64.b64decode(record[1], validate=True))
        if set(ue_sessions) != {request["supi"] for request in requests}:
            raise EvidenceUnavailable("Missing or unexpected per-SUPI session responses")
        matched = {}
        for request in requests:
            supi, smf, endpoint = request["supi"], request["smf"], request["endpoint"]
            if not re.fullmatch(r"imsi-[0-9]{15}", supi) or supi not in owned or nodes.count(supi) != 1 or supi in matched:
                raise EvidenceUnavailable("SUPI does not uniquely match a running Pod node")
            if smf.get("established") is not True or not isinstance(smf.get("sessionId"), str) or not smf["sessionId"].isdigit():
                raise EvidenceUnavailable("PDU session is not established")
            observed_sessions = ue_sessions[supi]
            expected_name = f"PDU Session{smf['sessionId']}"
            if not isinstance(observed_sessions, dict) or set(observed_sessions) != {expected_name}:
                raise EvidenceConflict("UE does not own exactly the expected PDU session")
            session = observed_sessions[expected_name]
            snssai = session.get("s-nssai", {})
            sd = snssai.get("sd")
            if isinstance(sd, str):
                sd = int(sd, 16)
            if (session.get("state") != "PS-ACTIVE" or session.get("session-type") != "IPv4"
                    or session.get("address") != smf["ip"] or session.get("apn") != smf.get("dnn")
                    or type(snssai.get("sst")) is not int or snssai["sst"] != smf.get("sst")
                    or type(sd) is not int or sd != int(smf["sd"], 16)):
                raise EvidenceConflict("UE PDU identity/address/DNN/slice does not match native SMF")
            ipaddress.IPv4Address(endpoint)
            ipaddress.IPv4Address(smf["ip"])
            interfaces = [entry["ifname"] for entry in addresses if re.fullmatch(r"uesimtun[0-9]+", entry.get("ifname", ""))
                          and any(address.get("local") == smf["ip"] for address in entry.get("addr_info", []))]
            if len(interfaces) != 1 or interfaces[0] in {row["interface"] for row in matched.values()}:
                raise EvidenceIntegrityFault("PDU IP does not uniquely identify its UE TUN")
            matched[supi] = {"interface": interfaces[0], "smf": smf, "endpoint": endpoint,
                             "ueSessionId": next(iter(observed_sessions)).removeprefix("PDU Session"), "ueIp": session["address"]}
        result = []
        seen = set()
        for line in session_and_ping[1].splitlines():
            parts = line.split("\t")
            if len(parts) != 4:
                raise EvidenceIntegrityFault("Invalid per-UE probe response")
            supi, interface, code, epoch = parts
            if supi not in matched or supi in seen or interface != matched[supi]["interface"] or code not in {"0", "1"} or not epoch.isdigit():
                raise EvidenceConflict("Probe response identity mismatch")
            observed = float(epoch)
            # The UE command runs on the RAN VM while verification runs on the
            # Windows host.  NTP-synchronised clocks can still cross the old
            # one-second future boundary; keep the same bounded 2s allowance
            # used by native UPF evidence.
            if not fresh_probe_epoch(observed, started, time.time()):
                raise EvidenceUnavailable("Probe timestamp is stale or future dated")
            seen.add(supi)
            row = matched[supi]
            # POSIX date has whole-second resolution. The operation began at
            # started, so use that lower bound when truncation crosses intent.
            common = {"podUid": uid, "sessionId": row["ueSessionId"], "observedAt": timestamp(max(started, observed))}
            result.append({"supi": supi, "generation": generation,
                           "ue": {**common, "running": True, "tun": interface, "ip": row["ueIp"]},
                           "traffic": {**common, "success": code == "0", "interface": interface, "sourceIp": row["smf"]["ip"],
                                       "endpoint": row["endpoint"], "transmitted": 1, "received": int(code == "0")}})
        if seen != set(matched):
            raise EvidenceUnavailable("Missing per-UE probe response; sampling is not allowed")
        return result

    def probe_many(self, batches: list[tuple[dict, list[dict]]], *, cancel: Event | None = None,
                   deadline: float | None = None, workers: int = 8):
        if not 1 <= workers <= 16:
            raise ValueError("Probe worker limit must be between 1 and 16")
        cancel = cancel or Event()
        deadline = deadline or time.monotonic() + 12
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
                raise EvidenceUnavailable("Batched UE evidence collection failed or exceeded its deadline") from None
        return result

"""Private, sequential read-only probe transport; batches are not snapshots."""



# The pinned UERANSIM image already provides Python. No remote YAML dependency.
# Temporary files cap what is retained/read in memory, and each child is waited
# for (including on timeout) before the outer exec exits.
BATCH_SCRIPT = r'''
import json,os,re,subprocess,sys,tempfile,time
if os.name=='posix':
    import resource
    resource.setrlimit(resource.RLIMIT_FSIZE,(65537,65537))
request=json.loads(sys.argv[1])
# Include transport/startup delay, rather than starting a fresh full budget
# after kubectl eventually reaches the container. Never extend the local cap.
deadline=time.monotonic()+min(request['timeout'],request['wall_deadline']-time.time())
out={}
for name,command in request['probes']:
    args=[]
    for arg in command:
        if arg=='@probe-node':
            arg=out['node'].strip()
            if not re.fullmatch(r'[A-Za-z0-9_.:-]{1,128}',arg):
                raise ValueError('invalid node')
        args.append(arg)
    remaining=deadline-time.monotonic()
    if remaining<=0: raise TimeoutError('batch deadline')
    with tempfile.TemporaryFile() as output:
        result=subprocess.run(args,stdout=output,stderr=subprocess.DEVNULL,
            timeout=remaining,check=False)
        if result.returncode: raise ValueError('probe failed')
        output.seek(0); raw=output.read(65537)
        if len(raw)>65536: raise ValueError('probe output exceeds limit')
        out[name]=raw.decode('utf-8',errors='strict')
if time.monotonic()>deadline: raise TimeoutError('batch deadline')
frame=json.dumps({'schema':'cityverse.probe-batch/v1','outputs':out},separators=(',',':'))
if len(frame.encode())>1048576: raise ValueError('frame exceeds limit')
print(frame)
'''


def read_probe_batch(execute, probes, *, timeout=6, outer_timeout=8):
    """Run trusted argv probes; reject partial, duplicate or oversized frames."""
    names=[name for name,_ in probes]
    if (not names or len(names)>32 or len(set(names))!=len(names)
            or any(not isinstance(name,str) or not name for name in names)
            or not 0<timeout<=10 or outer_timeout-timeout<2):
        raise EvidenceIntegrityFault('Invalid native probe batch')
    request=json.dumps({'probes':probes,'timeout':timeout,'wall_deadline':time.time()+timeout},separators=(',',':'))
    def unique(pairs):
        result={}
        for key,value in pairs:
            if key in result: raise ValueError('duplicate frame key')
            result[key]=value
        return result
    try:
        raw=execute('python','-c',BATCH_SCRIPT,request)
        if len(raw.encode())>1024*1024: raise ValueError('frame exceeds limit')
        frame=json.loads(raw,object_pairs_hook=unique)
        outputs=frame['outputs']
        if (set(frame)!={'schema','outputs'} or frame['schema']!='cityverse.probe-batch/v1'
                or not isinstance(outputs,dict) or set(outputs)!=set(names)
                or any(not isinstance(value,str) or len(value.encode())>65536 for value in outputs.values())):
            raise ValueError('invalid frame')
        return outputs
    except EvidenceError:
        raise
    except Exception:
        raise EvidenceUnavailable('Native probe batch failed or incomplete') from None

"""Isolated UERANSIM gNB and reciprocal AMF kernel SCTP evidence."""


from backend.onprem.core.time_codec import seconds
from backend.onprem.core.settings import SLICES


class NativeDeviceRanReader:
    def __init__(self,driver,*,namespace,pod_name,container,image,amf_namespace,amf_selector,groups,n3_addresses,clock=time.time):
        self.driver=driver
        self.namespace,self.pod_name,self.container=namespace,pod_name,container
        self.image,self.amf_namespace,self.amf_selector=image,amf_namespace,amf_selector
        self.groups,self.clock=tuple(groups),clock
        if (not isinstance(n3_addresses,dict) or set(n3_addresses)!=set(self.groups)
                or len(set(n3_addresses.values()))!=len(n3_addresses)):
            raise ValueError('Explicit isolated N3 interface addresses required')
        self.n3_addresses={k:str(ipaddress.IPv4Address(v)) for k,v in sorted(n3_addresses.items())}
        profile=getattr(driver,'device_profile',None)
        if (not self.groups or len(set(self.groups))!=len(self.groups) or not set(self.groups)<=set(SLICES)
                or not image or '@sha256:' not in image or not re.fullmatch(r'cityverse-device-[a-z0-9-]{1,40}',namespace)
                or pod_name!='gnb-device'
                or profile is None or getattr(driver,'image',None)!=image
                or image.split('@')[-1]!=getattr(profile,'image_digest',None)
                or not getattr(profile,'source_revision',None)):
            raise ValueError('Commissioned isolated RAN configuration required')

    def _network_policy(self,pod,config,observed):
        from backend.onprem.runtime.ue.devices import INIT
        spec=pod['spec'];expected=[dict(interface='n3'+str(i),address=ip) for i,(_,ip) in enumerate(self.n3_addresses.items())]
        if (any(spec.get(k,False) is not False for k in ('hostNetwork','hostPID','hostIPC','shareProcessNamespace'))
                or spec.get('ephemeralContainers',[])!=[]
                or spec.get('automountServiceAccountToken') is not False
                or spec.get('volumes')!=[{'name':'config','emptyDir':{'medium':'Memory'}}]
                or len(spec.get('initContainers',[]))!=1 or len(spec.get('containers',[]))!=1):
            raise EvidenceIntegrityFault('Isolated RAN namespace boundary changed')
        init=spec['initContainers'][0];runtime=spec['containers'][0]
        defaults={'terminationMessagePath','terminationMessagePolicy','imagePullPolicy','resources'}
        if (set(init)-({'name','image','command','env','securityContext','volumeMounts'}|defaults)
                or set(runtime)-({'name','image','command','securityContext','volumeMounts'}|defaults)
                or init.get('name')!='config' or init.get('image')!=self.image or init.get('command')!=['python','-c',INIT]
                or init.get('securityContext')!={'privileged':True,'allowPrivilegeEscalation':True,'readOnlyRootFilesystem':True}
                or init.get('volumeMounts')!=[{'name':'config','mountPath':'/run/gnb'}]
                or runtime.get('name')!=self.container or runtime.get('image')!=self.image
                or runtime.get('command')!=['/ueransim/nr-gnb','-c','/run/gnb/gnb.yaml']
                or runtime.get('securityContext')!={'allowPrivilegeEscalation':False,'capabilities':{'drop':['ALL']}}
                or runtime.get('volumeMounts')!=[{'name':'config','mountPath':'/run/gnb','readOnly':True}]):
            raise EvidenceIntegrityFault('Isolated RAN sealed init or runtime specification changed')
        env=init.get('env',[])
        if len(env)!=3 or {x.get('name') for x in env}!={'RAN_CONFIG','POD_IP','ARP_INTERFACES'}:
            raise EvidenceIntegrityFault('Isolated RAN setup environment changed')
        values={x['name']:x for x in env}
        if any(set(values[k])!={'name','value'} for k in ('RAN_CONFIG','ARP_INTERFACES')):
            raise EvidenceIntegrityFault('Isolated RAN setup values changed')
        pod_ip=values['POD_IP'];reference=pod_ip.get('valueFrom',{}).get('fieldRef',{})
        if (set(pod_ip)!={'name','valueFrom'} or set(pod_ip['valueFrom'])!={'fieldRef'}
                or reference.get('fieldPath')!='status.podIP' or reference.get('apiVersion','v1')!='v1'
                or set(reference)-{'fieldPath','apiVersion'}):
            raise EvidenceIntegrityFault('Isolated RAN Pod address source changed')
        declared=json.loads(values['RAN_CONFIG']['value'])
        declared.update(linkIp=pod['status']['podIP'],gtpIp=pod['status']['podIP'],gtpAdvertiseIp=pod['status']['podIP'])
        if declared!=config or json.loads(values['ARP_INTERFACES']['value'])!=expected:
            raise EvidenceIntegrityFault('Isolated RAN setup declaration changed')
        states=pod['status'].get('initContainerStatuses',[])
        if (len(states)!=1 or states[0].get('name')!='config' or states[0].get('restartCount')!=0
                or states[0].get('state',{}).get('terminated',{}).get('exitCode')!=0
                or not states[0].get('containerID') or not states[0].get('imageID','').endswith(self.image.split('@')[-1])):
            raise EvidenceUnavailable('Isolated RAN setup did not complete in pinned incarnation')
        wanted={p['interface']:{'address':p['address'],'arpAnnounce':2} for p in expected}
        if observed!=wanted:
            raise EvidenceUnavailable('Isolated RAN native N3 ARP source policy unavailable')
        return observed

    def _probes(self, opening):
        expected=[dict(interface='n3'+str(i),address=ip) for i,(_,ip) in enumerate(self.n3_addresses.items())]
        policy="import json,socket,fcntl,struct,sys;policies=json.loads(sys.argv[1]);out={};\nfor p in policies:\n name=p['interface'];sock=socket.socket(socket.AF_INET,socket.SOCK_DGRAM);address=socket.inet_ntoa(fcntl.ioctl(sock.fileno(),0x8915,struct.pack('256s',name.encode()))[20:24]);sock.close();out[name]={'address':address,'arpAnnounce':int(open('/proc/sys/net/ipv4/conf/'+name+'/arp_announce').read())}\nprint(json.dumps(out))"
        probes=[('process',['sh','-ec',"readlink /proc/1/exe; awk '{print $22}' /proc/1/stat; cat /proc/sys/kernel/random/boot_id"]),
            ('config',['cat','/run/gnb/gnb.yaml']),
            ('policy',['python','-c',policy,json.dumps(expected)])]
        if opening:
            probes += [('node',['/ueransim/nr-cli','--dump']),
                *[(name,['/ueransim/nr-cli','@probe-node','--exec',name]) for name in ('status','amf-list','ue-list')],
                ('sctp',['cat','/proc/net/sctp/assocs'])]
        return probes

    def _run(self,namespace,args):
        result=self.driver.runner(['kubectl','--context',self.driver.context,'--namespace',namespace,*args],
            text=True,capture_output=True,timeout=8,check=False)
        if result.returncode or len(result.stdout.encode())>1024*1024:
            raise EvidenceUnavailable('Native isolated RAN read failed')
        return result.stdout

    @staticmethod
    def _pair(first,second):
        # A failed sibling must finish before this phase returns or raises.
        # Existing runner wrappers clip both reads to their common deadline.
        with ThreadPoolExecutor(max_workers=2) as pool:
            left=pool.submit(first);right=pool.submit(second)
            return left.result(),right.result()

    @staticmethod
    def _identity(pod,container,image=None):
        meta=pod.get('metadata',{})
        spec=[c for c in pod.get('spec',{}).get('containers',[]) if c.get('name')==container]
        status=[c for c in pod.get('status',{}).get('containerStatuses',[]) if c.get('name')==container]
        if (not meta.get('uid') or meta.get('deletionTimestamp') or pod.get('status',{}).get('phase')!='Running'
            or len(spec)!=1 or len(status)!=1 or status[0].get('ready') is not True):
            raise EvidenceUnavailable('Native isolated RAN incarnation unavailable')
        current=status[0]
        if (not isinstance(current.get('containerID'),str) or not current['containerID']
                or type(current.get('restartCount')) is not int or current['restartCount']<0):
            raise EvidenceUnavailable('Native isolated RAN container incarnation unavailable')
        if image and (spec[0].get('image')!=image or not current.get('imageID','').endswith(image.split('@')[-1])):
            raise EvidenceIntegrityFault('Native isolated RAN image changed')
        return {'containerId':current['containerID'],'restartCount':current['restartCount'],
                'imageId':current['imageID'],'podUid':meta['uid'],'podIp':pod['status'].get('podIP'),
                'profile':meta.get('labels',{}).get('cityverse.io/profile'),
                'managedBy':meta.get('labels',{}).get('cityverse.io/managed-by')}

    def __call__(self,unused_pods):
        from backend.onprem.domain.evidence.sessions import current_ngap_peer
        started=timestamp(self.clock())
        pod_raw,amfs_raw=self._pair(
            lambda:self._run(self.namespace,['get','pod',self.pod_name,'-o','json']),
            lambda:self._run(self.amf_namespace,['get','pods','-l',self.amf_selector,'-o','json']))
        pod=json.loads(pod_raw)
        if (pod.get('metadata',{}).get('name')!=self.pod_name or pod['metadata'].get('namespace')!=self.namespace
                or pod['metadata'].get('labels',{}).get('cityverse.io/managed-by')!='isolated-device-ran'
                or pod['metadata'].get('labels',{}).get('cityverse.io/profile')!=self.driver.device_profile.source_revision):
            raise EvidenceConflict('Native isolated RAN profile ownership changed')
        gnb_identity=self._identity(pod,self.container,self.image)
        amfs=json.loads(amfs_raw)['items']
        if len(amfs)!=1:
            raise EvidenceUnavailable('Unique native AMF Pod required')
        amf=amfs[0]
        amf_identity=self._identity(amf,'amf')
        def exec_gnb(*args):
            return self._run(self.namespace,['exec',self.pod_name,'-c',self.container,'--',*args])
        def process(raw):
            rows=raw.splitlines()
            if (len(rows)!=3 or rows[0]!='/ueransim/nr-gnb' or not rows[1].isdigit() or int(rows[1])<=0
                    or not re.fullmatch(r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}',rows[2])):
                raise EvidenceUnavailable('Native isolated gNB process incarnation unavailable')
            return rows[2]+':'+rows[1]
        opening=read_probe_batch(exec_gnb,self._probes(True))
        process_epoch=process(opening['process'])
        node=opening['node'].strip()
        if not re.fullmatch(r'[A-Za-z0-9_.:-]{1,128}',node):
            raise EvidenceUnavailable('Unique isolated gNB CLI node required')
        config=yaml.safe_load(opening['config'])
        network_policy=self._network_policy(pod,config,json.loads(opening['policy']))
        wanted={(SLICES[g]['sst'],int(SLICES[g]['sd'],16)) for g in self.groups}
        declared=config.get('slices',[]) if isinstance(config,dict) else []
        if (not isinstance(declared,list) or len(declared)!=len(wanted)
                or any(not isinstance(s,dict) or type(s.get('sst')) is not int or type(s.get('sd')) is not int for s in declared)
                or {(s['sst'],s['sd']) for s in declared}!=wanted
                or any(config.get(k)!=gnb_identity['podIp'] for k in ('linkIp','gtpIp','gtpAdvertiseIp'))):
            raise EvidenceIntegrityFault('Native isolated RAN sealed slice or endpoint configuration changed')
        status=yaml.safe_load(opening['status'])
        peers=yaml.safe_load(opening['amf-list'])
        if not isinstance(peers,list) or len(peers)!=1 or type(peers[0].get('id')) is not int:
            raise EvidenceUnavailable('Unique native gNB AMF context required')
        info_raw,amf_sctp=self._pair(
            lambda:exec_gnb('/ueransim/nr-cli',node,'--exec','amf-info '+str(peers[0]['id'])),
            lambda:self._run(self.amf_namespace,['exec',amf['metadata']['name'],'-c','amf','--','cat','/proc/net/sctp/assocs']))
        info=yaml.safe_load(info_raw)
        contexts=yaml.safe_load(opening['ue-list'])
        if contexts is None: contexts=[]
        if (not isinstance(contexts,list) or len(contexts)>1000
                or any(not isinstance(r,dict) or type(r.get('ue-id')) is not int or r['ue-id']<=0
                       or any(type(r.get(k)) is not int or r[k]<0 for k in ('ran-ngap-id','amf-ngap-id')) for r in contexts)
                or len({r['ue-id'] for r in contexts})!=len(contexts)):
            raise EvidenceIntegrityFault('Native gNB UE context list malformed')
        gnb_sctp=opening['sctp']
        peer=current_ngap_peer(config,status,peers,info,gnb_sctp,amf_sctp)
        closing_probes=read_probe_batch(exec_gnb,self._probes(False))
        closing_raw,closing_amf_raw=self._pair(
            lambda:self._run(self.namespace,['get','pod',self.pod_name,'-o','json']),
            lambda:self._run(self.amf_namespace,['get','pod',amf['metadata']['name'],'-o','json']))
        closing=json.loads(closing_raw);closing_amf=json.loads(closing_amf_raw)
        if (self._identity(closing,self.container,self.image)!=gnb_identity or self._identity(closing_amf,'amf')!=amf_identity
                or process(closing_probes['process'])!=process_epoch or yaml.safe_load(closing_probes['config'])!=config
                or self._network_policy(closing,config,json.loads(closing_probes['policy']))!=network_policy):
            raise EvidenceUnavailable('Native isolated RAN incarnation changed')
        proof={'source':'native-ngap-sctp/v2','ngapAssociated':True,'available':True,'observedAt':started,
            'podUid':gnb_identity['podUid'],'gnbIncarnation':gnb_identity,'amfIncarnation':amf_identity,'peer':peer,
            'gnbPodIp':pod['status']['podIP'],'gnbSearchEndpoint':self.driver.device_profile.gnb_search_endpoint,
            'contextScope':'shared-isolated-gnb-all-nssai','sharedGnBId':gnb_identity['podUid'],
            'processEpoch':process_epoch,'sourceRevision':self.driver.device_profile.source_revision,
            'imageDigest':self.driver.device_profile.image_digest,
            'n3NetworkPolicy':network_policy,
            'nativeContextCount':len(contexts),'nativeContexts':contexts}
        # These aliases carry the SAME shared gNB proof. They are not per-slice
        # counts and callers must deduplicate sharedGnBId when displaying totals.
        return {group:dict(proof) for group in self.groups}

    def context_proof(self):
        """One actual shared gNB read, with aliases explicitly deduplicated."""
        rows=self([])
        return {'source':'native-isolated-gnb-contexts/v1','scope':'commissioned-isolated-device-ran',
                'groups':list(self.groups),'imageDigest':self.driver.device_profile.image_digest,
                'sourceRevision':self.driver.device_profile.source_revision,
                'endpoint':self.driver.device_profile.gnb_search_endpoint,'readouts':rows,
                'observedAt':min(r['observedAt'] for r in rows.values())}


def verified_isolated_contexts(proof,profile,groups,*,now=None):
    """Validate the shared native proof without converting it to four gNBs."""
    now=time.time() if now is None else now
    if (not isinstance(proof,dict) or proof.get('source')!='native-isolated-gnb-contexts/v1'
            or proof.get('scope')!='commissioned-isolated-device-ran'
            or proof.get('imageDigest')!=profile.image_digest or proof.get('sourceRevision')!=profile.source_revision
            or proof.get('endpoint')!=profile.gnb_search_endpoint or proof.get('groups')!=list(groups)
            or not isinstance(proof.get('readouts'),dict) or set(proof['readouts'])!=set(groups)):
        raise EvidenceConflict('Native isolated context proof profile mismatch')
    shared={};clocks=[]
    for group,row in proof['readouts'].items():
        identity=row.get('gnbIncarnation',{})
        amf=row.get('amfIncarnation',{})
        contexts=row.get('nativeContexts')
        if (row.get('source')!='native-ngap-sctp/v2' or row.get('available') is not True or row.get('ngapAssociated') is not True
                or row.get('contextScope')!='shared-isolated-gnb-all-nssai' or not row.get('sharedGnBId')
                or row['sharedGnBId']!=row.get('podUid') or row['sharedGnBId']!=identity.get('podUid')
                or row.get('gnbSearchEndpoint')!=profile.gnb_search_endpoint
                or row.get('sourceRevision')!=profile.source_revision or row.get('imageDigest')!=profile.image_digest
                or not identity.get('containerId') or identity.get('restartCount')!=0
                or not str(identity.get('imageId','')).endswith(profile.image_digest)
                or not amf.get('podUid') or not amf.get('containerId')
                or row.get('peer',{}).get('ngSetupState')!='CONNECTED'
                or not re.fullmatch(r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}:[1-9][0-9]*',str(row.get('processEpoch','')))
                or not isinstance(contexts,list) or type(row.get('nativeContextCount')) is not int
                or row['nativeContextCount']!=len(contexts)
                or not is_fresh(seconds(row.get('observedAt')), now, EVIDENCE_WINDOW)):
            raise EvidenceUnavailable('Native isolated context identity or freshness unavailable')
        try:
            ipaddress.IPv4Address(row['gnbPodIp'])
        except (ValueError,KeyError):
            raise EvidenceUnavailable('Native isolated context endpoint unavailable') from None
        if row['gnbPodIp']!=identity.get('podIp'):
            raise EvidenceConflict('Native isolated context endpoint changed')
        canonical=json.dumps(row,sort_keys=True,separators=(',',':'))
        if row['sharedGnBId'] in shared and shared[row['sharedGnBId']]['canonical']!=canonical:
            raise EvidenceIntegrityFault('Native shared gNB aliases disagree')
        shared[row['sharedGnBId']]={'canonical':canonical,'ueCount':len(contexts),'processEpoch':row['processEpoch']}
        clocks.append(seconds(row['observedAt']))
    if len(shared)!=1:
        raise EvidenceIntegrityFault('Exactly one commissioned isolated gNB required')
    return {'uniqueGnBCount':len(shared),'ueCount':sum(r['ueCount'] for r in shared.values()),
            'observed':clocks,'sharedGnBs':{key:{k:v for k,v in row.items() if k!='canonical'} for key,row in shared.items()}}

def read_nas_states(self, pods, generation, cancel, deadline):
    """All owned NAS nodes, including those without SMF; unknown is not health."""
    if getattr(self.driver, 'backend', None) == 'free-ran-ue':
        # No per-UE NAS status endpoint exists. AMF/SMF/native TUN and
        # gNB API observations remain independent; do not synthesize NAS.
        return {}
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
