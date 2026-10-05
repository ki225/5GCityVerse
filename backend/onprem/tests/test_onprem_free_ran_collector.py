"""Free-RAN evidence cannot be satisfied by Pod readiness alone."""
import json
import subprocess
from types import SimpleNamespace

from backend.onprem.evidence.collector import NativeCollector
from backend.onprem.evidence import collector as onprem_collector
from backend.onprem.runtime.ue import SLICES, ran_connected, seconds


HEADER = "ASSOC SOCK STY SST ST HBKT ASSOC-ID TX_QUEUE RX_QUEUE UID INODE LPORT RPORT LADDRS <-> RADDRS HBINT INS OUTS MAXRT T1X T2X RTXC wmema wmemq sndbuf rcvbuf\n"


def assoc(local, remote, local_port, remote_port, number):
    return (f"1 2 0 0 3 0 {number} 0 0 0 0 {local_port} {remote_port} "
            f"{local} <-> {remote} " + "0 " * 11 + "\n")


def pod(app, container):
    return {"metadata": {"name": app + "-pod", "uid": app + "-uid",
                         "namespace": "free5gc-onprem",
                         "labels": {"app.kubernetes.io/name": app}},
            "status": {"phase": "Running", "containerStatuses": [
                {"name": container, "ready": True, "restartCount": 0,
                 "containerID": "containerd://" + "a" * 64,
                 "imageID": "sha256:" + "b" * 64}]}}


def test_free_ran_gnb_evidence_requires_api_and_reciprocal_sctp(monkeypatch):
    stamps = iter(("2026-10-02T22:00:00Z", "2026-10-02T22:00:09Z",
                   "2026-10-02T22:00:10Z", "2026-10-02T22:00:19Z"))
    monkeypatch.setattr(onprem_collector, "timestamp", lambda: next(stamps))
    names = list(SLICES)
    pods = [pod("free5gc-amf", "amf"), *(pod("gnb-" + name, "gnb-" + name) for name in names)]
    amf_sctp = HEADER + "".join(
        assoc("172.22.2.10", f"172.22.2.{31 + index}", 38412, 40000 + index, 10 + index)
        for index, _ in enumerate(names))
    def runner(command, **_kwargs):
        if "--raw" in command:
            app = command[-1].split('/pods/', 1)[1].split(':', 1)[0]
            if app == "free5gc-amf-pod":
                result = json.dumps({"schemaVersion":"cityverse.ran-evidence/v1","role":"amf",
                    "observedAt":"2026-10-02T22:00:00Z","sctp":amf_sctp})
            else:
                name = app.removeprefix("gnb-").removesuffix("-pod"); index = names.index(name)
                result = json.dumps({"schemaVersion":"cityverse.ran-evidence/v1","role":"gnb",
                    "observedAt":"2026-10-02T22:00:00Z",
                    "config":{"gnbName":"cv-fru-"+name,"ranN2Ip":f"172.22.2.{31+index}","amfN2Ip":"172.22.2.10","amfN2Port":38412},
                    "info":{"gnbInfo":{"gnbName":"cv-fru-"+name,"plmnId":"20893","snssai":{"sst":str(SLICES[name]["sst"]),"sd":SLICES[name]["sd"]},"ranUeList":[]}},
                    "sctp":HEADER+assoc(f"172.22.2.{31+index}","172.22.2.10",40000+index,38412,20+index)})
        elif "get" in command:
            result = json.dumps({"items": pods})
        else:
            app = command[command.index("exec") + 1]
            container = command[command.index("-c") + 1]
            if app == "free5gc-amf-pod":
                result = amf_sctp
            else:
                name = app.removeprefix("gnb-").removesuffix("-pod")
                index = names.index(name)
                if container == "gnb-" + name:
                    result = json.dumps({"gnb": {"gnbName": "cv-fru-" + name,
                        "ranN2Ip": f"172.22.2.{31 + index}",
                        "amfN2Ip": "172.22.2.10", "amfN2Port": 38412}})
                else:
                    result = json.dumps({"info": {"gnbInfo": {
                        "gnbName": "cv-fru-" + name, "plmnId": "20893",
                        "snssai": {"sst": str(SLICES[name]["sst"]), "sd": SLICES[name]["sd"]},
                        "ranUeList": []}},
                        "sctp": HEADER + assoc(f"172.22.2.{31 + index}", "172.22.2.10",
                                                 40000 + index, 38412, 20 + index)})
        return subprocess.CompletedProcess(command, 0, result, "")
    collector = NativeCollector.__new__(NativeCollector)
    collector.driver = SimpleNamespace(context="cityverse-kubeadm-lab", namespace="free5gc-onprem",
                                       backend="free-ran-ue")
    collector.runner = runner
    proof = collector._gnb(pods)
    assert set(proof) == set(names)
    assert all(item["ngapAssociated"] is True and item["ueCount"] == 0 for item in proof.values())
    assert {item["observedAt"] for item in proof.values()} == {"2026-10-02T22:00:09Z"}
    health = {"ranHealth": {"source": "native-ngap-sctp/v2", "connected": True,
                            "slices": proof}}
    completed = seconds("2026-10-02T22:00:09Z")
    assert ran_connected(health, completed)
    assert not ran_connected(health, completed + 15.001)

    def broken_runner(command, **kwargs):
        result = runner(command, **kwargs)
        if "--raw" in command and '/pods/free5gc-amf-pod:' in command[-1]:
            body=json.loads(result.stdout);body['sctp']=HEADER
            return subprocess.CompletedProcess(command, 0, json.dumps(body), "")
        return result
    collector.runner = broken_runner
    proof = collector._gnb(pods)
    assert all(item["ngapAssociated"] is False for item in proof.values())
    assert {item["observedAt"] for item in proof.values()} == {"2026-10-02T22:00:10Z"}


def test_free_ran_gnb_accepts_prefixed_and_bare_imsi_but_rejects_canonical_duplicates():
    names = list(SLICES)
    pods = [pod("free5gc-amf", "amf"), *(pod("gnb-" + name, "gnb-" + name) for name in names)]
    amf_sctp = HEADER + "".join(
        assoc("172.22.2.10", f"172.22.2.{31 + index}", 38412, 40000 + index, 10 + index)
        for index, _ in enumerate(names))
    mode = {'value': 'prefixed'}
    def runner(command, **_kwargs):
        if "--raw" in command:
            app=command[-1].split('/pods/',1)[1].split(':',1)[0]
            if app=="free5gc-amf-pod":result=json.dumps({"schemaVersion":"cityverse.ran-evidence/v1","role":"amf","observedAt":onprem_collector.timestamp(),"sctp":amf_sctp})
            else:
                name=app.removeprefix("gnb-").removesuffix("-pod");index=names.index(name)
                values={'prefixed':['imsi-208930100000001'],'bare':['208930100000001'],
                    'duplicate':['imsi-208930100000001','208930100000001'],'malformed':['IMSI-208930100000001']}[mode['value']]
                result=json.dumps({"schemaVersion":"cityverse.ran-evidence/v1","role":"gnb","observedAt":onprem_collector.timestamp(),
                    "config":{"gnbName":"cv-fru-"+name,"ranN2Ip":f"172.22.2.{31+index}","amfN2Ip":"172.22.2.10","amfN2Port":38412},
                    "info":{"gnbInfo":{"gnbName":"cv-fru-"+name,"plmnId":"20893","snssai":{"sst":str(SLICES[name]["sst"]),"sd":SLICES[name]["sd"]},"ranUeList":[{"imsi":v} for v in values]}},
                    "sctp":HEADER+assoc(f"172.22.2.{31+index}","172.22.2.10",40000+index,38412,20+index)})
        elif "get" in command:
            result = json.dumps({"items": pods})
        else:
            app = command[command.index("exec") + 1]; container = command[command.index("-c") + 1]
            if app == "free5gc-amf-pod": result = amf_sctp
            else:
                name = app.removeprefix("gnb-").removesuffix("-pod"); index = names.index(name)
                if container == "gnb-" + name:
                    result = json.dumps({"gnb": {"gnbName": "cv-fru-" + name, "ranN2Ip": f"172.22.2.{31 + index}", "amfN2Ip": "172.22.2.10", "amfN2Port": 38412}})
                else:
                    values = {'prefixed':['imsi-208930100000001'], 'bare':['208930100000001'],
                              'duplicate':['imsi-208930100000001','208930100000001'], 'malformed':['IMSI-208930100000001']}[mode['value']]
                    result = json.dumps({"info":{"gnbInfo":{"gnbName":"cv-fru-"+name,"plmnId":"20893","snssai":{"sst":str(SLICES[name]["sst"]),"sd":SLICES[name]["sd"]},"ranUeList":[{"imsi":v} for v in values]}},"sctp":HEADER+assoc(f"172.22.2.{31+index}","172.22.2.10",40000+index,38412,20+index)})
        return subprocess.CompletedProcess(command, 0, result, "")
    collector=NativeCollector.__new__(NativeCollector); collector.driver=SimpleNamespace(context="cityverse-kubeadm-lab",namespace="free5gc-onprem",backend="free-ran-ue"); collector.runner=runner
    for accepted in ('prefixed','bare'):
        mode['value']=accepted; assert all(x['available'] for x in collector._gnb(pods).values())
    for rejected in ('duplicate','malformed'):
        mode['value']=rejected; assert all(not x['available'] for x in collector._gnb(pods).values())


def test_free_ran_gnb_retries_one_transport_failure_but_not_missing_sctp(monkeypatch):
    names = list(SLICES)
    pods = [pod("free5gc-amf", "amf"), *(pod("gnb-" + name, "gnb-" + name) for name in names)]
    amf_sctp = HEADER + "".join(
        assoc("172.22.2.10", f"172.22.2.{31 + index}", 38412, 40000 + index, 10 + index)
        for index, _ in enumerate(names))
    failed_once = set()
    missing_sctp = {'value': False}
    def runner(command, **_kwargs):
        if "--raw" in command:
            app=command[-1].split('/pods/',1)[1].split(':',1)[0]
            if app=="free5gc-amf-pod":result=json.dumps({"schemaVersion":"cityverse.ran-evidence/v1","role":"amf","observedAt":onprem_collector.timestamp(),"sctp":amf_sctp})
            else:
                name=app.removeprefix("gnb-").removesuffix("-pod");index=names.index(name)
                if name not in failed_once:
                    failed_once.add(name)
                    if name=="embb":raise subprocess.TimeoutExpired(command,5)
                    return subprocess.CompletedProcess(command,1,"","transient proxy failure")
                result=json.dumps({"schemaVersion":"cityverse.ran-evidence/v1","role":"gnb","observedAt":onprem_collector.timestamp(),
                    "config":{"gnbName":"cv-fru-"+name,"ranN2Ip":f"172.22.2.{31+index}","amfN2Ip":"172.22.2.10","amfN2Port":38412},
                    "info":{"gnbInfo":{"gnbName":"cv-fru-"+name,"plmnId":"20893","snssai":{"sst":str(SLICES[name]["sst"]),"sd":SLICES[name]["sd"]},"ranUeList":[]}},
                    "sctp":HEADER if missing_sctp['value'] else HEADER+assoc(f"172.22.2.{31+index}","172.22.2.10",40000+index,38412,20+index)})
        elif "get" in command:
            result = json.dumps({"items": pods})
        else:
            app = command[command.index("exec") + 1]; container = command[command.index("-c") + 1]
            if app == "free5gc-amf-pod": result = amf_sctp
            else:
                name = app.removeprefix("gnb-").removesuffix("-pod"); index = names.index(name)
                if container == "gnb-" + name:
                    result = json.dumps({"gnb": {"gnbName": "cv-fru-" + name, "ranN2Ip": f"172.22.2.{31 + index}", "amfN2Ip": "172.22.2.10", "amfN2Port": 38412}})
                else:
                    if name not in failed_once:
                        failed_once.add(name)
                        if name == "embb":
                            raise subprocess.TimeoutExpired(command, 5)
                        return subprocess.CompletedProcess(command, 1, "", "transient exec failure")
                    result = json.dumps({"info":{"gnbInfo":{"gnbName":"cv-fru-"+name,"plmnId":"20893","snssai":{"sst":str(SLICES[name]["sst"]),"sd":SLICES[name]["sd"]},"ranUeList":[]}},
                                         "sctp":HEADER if missing_sctp['value'] else HEADER+assoc(f"172.22.2.{31+index}","172.22.2.10",40000+index,38412,20+index)})
        return subprocess.CompletedProcess(command, 0, result, "")
    collector=NativeCollector.__new__(NativeCollector); collector.driver=SimpleNamespace(context="cityverse-kubeadm-lab",namespace="free5gc-onprem",backend="free-ran-ue"); collector.runner=runner
    real_executor = onprem_collector.ThreadPoolExecutor
    worker_counts = []
    def bounded_executor(*args, **kwargs):
        worker_counts.append(kwargs.get('max_workers', args[0] if args else None))
        return real_executor(*args, **kwargs)
    monkeypatch.setattr(onprem_collector, 'ThreadPoolExecutor', bounded_executor)
    assert all(x['available'] for x in collector._gnb(pods).values())
    assert worker_counts == [2]
    missing_sctp['value']=True
    assert all(not x['available'] for x in collector._gnb(pods).values())
    assert worker_counts == [2, 2]
