import json
from types import SimpleNamespace
import pytest

from scripts.onprem.capture_batch_start_counters import CaptureBlocked, capture

UID1="06020838-ca6f-46ef-885c-b77524279e19"
UID2="2d12c53c-3334-474f-89fe-7c995d8d44cb"


def runner_factory(*, drift=False, retrans=True, cgroup_v1=False):
    calls=[];gets={}
    def run(argv,**kwargs):
        calls.append((argv,kwargs))
        if argv[5:7]==["get","pod"]:
            pod=argv[7];gets[pod]=gets.get(pod,0)+1
            uid=UID1 if pod=="cv-ue-g25-0" else UID2
            if drift and gets[pod]==2: uid=UID2 if uid==UID1 else UID1
            out=json.dumps({"metadata":{"name":pod,"uid":uid}})
        elif argv[-1]=="/sys/fs/cgroup/cpu.stat" and cgroup_v1:
            return SimpleNamespace(returncode=1,stdout="",stderr="missing")
        elif argv[-1] in ("/sys/fs/cgroup/cpu.stat","/sys/fs/cgroup/cpu/cpu.stat"):
            out="usage_usec 10\nnr_throttled 2\nthrottled_usec 7\n"
        elif argv[-1]=="/proc/net/netstat": out="TcpExt: SyncookiesSent TCPTimeouts\nTcpExt: 1 3\n"
        else:
            out="Tcp: RetransSegs OutSegs\nTcp: 4 20\n" if retrans else "Tcp: OutSegs\nTcp: 20\n"
        return SimpleNamespace(returncode=0,stdout=out,stderr="")
    return run,calls


def test_capture_has_fixed_argv_raw_counters_and_uid_fences():
    runner,calls=runner_factory();times=iter((100.0,101.0))
    value=capture(context="admin@kubernetes",namespace="free5gc-onprem",
        ue_pod="cv-ue-g25-0",ue_uid=UID1,n6_pod="n6-embb-x",n6_uid=UID2,
        label="before",runner=runner,timeout=7,clock=lambda:next(times))
    assert value["pods"]["ue"]["cpuStat"]["nr_throttled"]==2
    assert value["pods"]["n6"]["tcp"]["RetransSegs"]==4
    assert value["pods"]["ue"]["tcpExt"]["TCPTimeouts"]==3
    assert all(call[1]["timeout"]==7 and call[1]["check"] is False for call in calls)
    assert [c[0][-1] for c in calls if "exec" in c[0]]==[
        "/sys/fs/cgroup/cpu.stat","/proc/net/netstat","/proc/net/snmp"]*2
    assert "supi" not in json.dumps(value).lower() and "token" not in json.dumps(value).lower()


@pytest.mark.parametrize("fault",["uid","retrans","scope"])
def test_capture_fails_closed(fault):
    runner,_=runner_factory(drift=fault=="uid",retrans=fault!="retrans")
    kwargs=dict(context="admin@kubernetes",namespace="free5gc-onprem",
        ue_pod="cv-ue-g25-0",ue_uid=UID1,n6_pod="n6-embb-x",n6_uid=UID2,
        label="before",runner=runner,clock=lambda:100)
    if fault=="scope": kwargs["context"]="$(bad)"
    with pytest.raises(CaptureBlocked): capture(**kwargs)


def test_capture_uses_fixed_cgroup_v1_fallback():
    runner,calls=runner_factory(cgroup_v1=True)
    value=capture(context="admin@kubernetes",namespace="free5gc-onprem",
        ue_pod=None,ue_uid=None,n6_pod="n6-embb-x",n6_uid=UID2,label="after",
        runner=runner,clock=lambda:100)
    assert value["pods"]["n6"]["cpuStatPath"]=="/sys/fs/cgroup/cpu/cpu.stat"
    assert [c[0][-1] for c in calls if "exec" in c[0]][:2]==[
        "/sys/fs/cgroup/cpu.stat","/sys/fs/cgroup/cpu/cpu.stat"]
