"""Bounded actual UDP iperf3 UL/reverse-DL sampling in the owned UE netns.

Requires optional pinned `traffic` sidecars in UE and N6 Pods. No synthetic
rates, persistent background jobs, Pod creation, interface changes or retries.
"""
from concurrent.futures import ThreadPoolExecutor
import ipaddress
import json
import math
import os
import re
import subprocess
import time

from backend.onprem.policy.errors import PolicyBlocked


# Inner IPv4/UDP is 28 bytes; 1200 + 28 stays below the current upfgtp MTU 1464.
UDP_PAYLOAD_BYTES = 1200


class ReceiverWindowBlocked(PolicyBlocked):
    """Fixed failure with bounded numeric readout; never retain raw iperf JSON."""
    def __init__(self, diagnostic):
        super().__init__("Empty or inconsistent receiver window")
        self.diagnostic = diagnostic


def receiver_window_diagnostic(result):
    def bounded(value, maximum):
        return value if type(value) in (int, float) and math.isfinite(value) and 0 <= value <= maximum else None
    return {
        "secondsNonpositive": result["seconds"] <= 0,
        "packetsNonpositive": result["packets"] <= 0,
        "lossExceedsPackets": result["lost_packets"] > result["packets"],
        "noDeliveredPackets": result["lost_packets"] >= result["packets"],
        "bytesNonpositive": result["bytes"] <= 0,
        "rateNonpositive": result["bits_per_second"] <= 0,
        "seconds": bounded(result["seconds"], 120),
        "packets": bounded(result["packets"], 10_000_000),
        "lostPackets": bounded(result["lost_packets"], 10_000_000),
        "receivedBytes": bounded(result["bytes"], 1_000_000_000),
        "bitsPerSecond": bounded(result["bits_per_second"], 1_000_000_000),
    }


def sender_window_diagnostic(result):
    """Only bounded numeric iperf server sender counters; no peer or raw output."""
    def bounded(value, maximum):
        return value if type(value) in (int, float) and math.isfinite(value) and 0 <= value <= maximum else None
    return {"seconds": bounded(result["seconds"], 120),
            "packets": bounded(result["packets"], 10_000_000),
            "sentBytes": bounded(result["bytes"], 1_000_000_000),
            "bitsPerSecond": bounded(result["bits_per_second"], 1_000_000_000)}


def native_qos_enabled(value):
    """Parse the actual pinned gtp5g procfs ABI, not a guessed bare integer."""
    match = re.fullmatch(r"QoS Enable: ([01])", value.strip())
    if match is None:
        raise PolicyBlocked("Unrecognized native gtp5g QoS readback")
    return match[1] == "1"


def receiver_summary(report):
    if report.get("error"):
        raise PolicyBlocked("iperf receiver reported an error")
    end = report.get("end", {})
    result = end.get("sum_received") or end.get("sum")
    if not isinstance(result, dict) or result.get("sender") is not False:
        raise PolicyBlocked("Missing actual receiver summary")
    for key in ("bits_per_second", "seconds", "bytes", "packets", "lost_packets"):
        value = result.get(key)
        if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
            raise PolicyBlocked("Invalid receiver measurements")
    if (result["seconds"] <= 0 or result["packets"] <= 0 or result["lost_packets"] >= result["packets"]
            or result["bytes"] <= 0 or result["bits_per_second"] <= 0):
        raise ReceiverWindowBlocked(receiver_window_diagnostic(result))
    return result


def sender_summary(report):
    result = report.get("end", {}).get("sum_sent")
    if report.get("error") or not isinstance(result, dict) or result.get("sender") is not True:
        raise PolicyBlocked("Missing actual sender summary")
    for key in ("bits_per_second", "seconds", "bytes", "packets"):
        value = result.get(key)
        if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
            raise PolicyBlocked("Invalid actual offered-load measurements")
    return result


class IperfCapabilityTraffic:
    def __init__(self, kubectl, kubeconfig, context, namespace="free5gc-onprem", runner=subprocess.run):
        if not context or any(v in context.lower() for v in ("eks", "arn:", "kind", "minikube")):
            raise PolicyBlocked("Explicit dedicated kubeadm context required")
        self.prefix = [str(kubectl), "--kubeconfig", str(kubeconfig), "--context", context, "-n", namespace]
        self.runner = runner
        transport = os.environ.get('CITYVERSE_ONPREM_K8S_POD_READ_TRANSPORT', 'kubectl')
        if transport not in {'kubectl', 'api-https'}:
            raise PolicyBlocked('Unsupported trusted Kubernetes Pod read transport')
        self._metadata_pod_reader = None
        if transport == 'api-https':
            from backend.onprem.evidence.kubernetes_pod_read import KubernetesPodRead
            self._metadata_pod_reader = KubernetesPodRead(context, namespace, kubeconfig=kubeconfig)

    def _run(self, args, timeout=10):
        result = self.runner(self.prefix + args, text=True, capture_output=True, timeout=timeout, check=False)
        if result.returncode:
            raise PolicyBlocked("Scoped traffic command failed; no retry")
        return result.stdout

    def pod(self, name, uid):
        reader = getattr(self, '_metadata_pod_reader', None)
        if reader is None:
            pod = json.loads(self._run(["get", "pod", name, "-o", "json"]))
        else:
            from backend.onprem.runtime.ue import EvidenceUnavailable
            try:
                pod = reader.pod(name, deadline=time.monotonic() + 5)
            except EvidenceUnavailable:
                raise PolicyBlocked('Scoped traffic command failed; no retry') from None
        if pod["metadata"].get("uid") != uid or pod["metadata"].get("deletionTimestamp"):
            raise PolicyBlocked("Traffic Pod UID changed or is terminating")
        if not any(c["name"] == "traffic" for c in pod["spec"]["containers"]):
            raise PolicyBlocked("Pinned traffic sidecar is not available")
        return pod

    def sample(self, binding, ue_pod, receiver_pod, receiver_uid, endpoint, port,
               *, direction, offered_mbps=4, duration=10, guard):
        if direction not in {"ul", "dl"} or type(duration) is not int or not 5 <= duration <= 30:
            raise PolicyBlocked("Invalid fixed measurement window")
        if type(offered_mbps) is not int or not 1 <= offered_mbps <= 20 or type(port) is not int or not 1024 <= port <= 65535:
            raise PolicyBlocked("Invalid bounded traffic request")
        ipaddress.IPv4Address(endpoint)
        ipaddress.IPv4Address(binding["ip"])
        if not re.fullmatch(r"(?:uesimtun|ueTun)[0-9]+", binding["tun"]) or not re.fullmatch(r"cv-ue-g[0-9]+-[0-9]+", ue_pod) or not re.fullmatch(r"n6-[a-z0-9-]+", receiver_pod):
            raise PolicyBlocked("Invalid traffic resource identity")
        before = self.pod(ue_pod, binding["podUid"])
        self.pod(receiver_pod, receiver_uid)
        labels = before["metadata"].get("labels", {})
        supis = json.loads(before["metadata"].get("annotations", {}).get("cityverse.io/supis", "[]"))
        if (labels.get("cityverse.io/managed-by") != "onprem-ue-controller" or
                labels.get("cityverse.io/generation") != str(binding["generation"]) or binding["supi"] not in supis):
            raise PolicyBlocked("UE traffic ownership mismatch")
        addresses = json.loads(self._run(["exec", ue_pod, "-c", "ue", "--", "ip", "-j", "addr", "show"]))
        matches = [a["ifname"] for a in addresses if any(v.get("local") == binding["ip"] for v in a.get("addr_info", []))]
        if matches != [binding["tun"]] or guard(binding) is not True:
            raise PolicyBlocked("Fresh native PDU/TUN binding required")
        # Verify the executable on both targets before starting any listener.
        for name in (ue_pod, receiver_pod):
            self._run(["exec", name, "-c", "traffic", "--", "iperf3", "--version"])
        server = ["exec", receiver_pod, "-c", "traffic", "--", "timeout", str(duration + 15),
                  "iperf3", "-s", "-1", "-B", endpoint, "-p", str(port), "-J"]
        client = ["exec", ue_pod, "-c", "traffic", "--", "timeout", str(duration + 10), "iperf3",
                  "-c", endpoint, "-p", str(port), "-u", "-b", str(offered_mbps) + "M", "-t", str(duration),
                  "-l", str(UDP_PAYLOAD_BYTES),
                  "-B", binding["ip"], "--bind-dev", binding["tun"], "-J", "--get-server-output"]
        if direction == "dl":
            client.append("-R")
        started = time.time()
        with ThreadPoolExecutor(max_workers=1) as executor:
            server_future = executor.submit(self._run, server, duration + 18)
            # Listener startup delay is not success evidence; any race fails,
            # and timeout owns termination of this one-shot server process.
            time.sleep(0.5)
            client_raw = json.loads(self._run(client, duration + 13))
            server_raw = json.loads(server_future.result(timeout=duration + 18))
        self.pod(ue_pod, binding["podUid"])
        self.pod(receiver_pod, receiver_uid)
        if guard(binding) is not True or client_raw.get("error") or server_raw.get("error"):
            raise PolicyBlocked("Traffic sample lost native ownership or failed")
        connected = client_raw.get("start", {}).get("connected", [])
        if len(connected) != 1 or connected[0].get("local_host") != binding["ip"] or connected[0].get("remote_host") != endpoint:
            raise PolicyBlocked("iperf did not use the exact UE/N6 binding")
        test = client_raw.get("start", {}).get("test_start", {})
        if (test.get("protocol") != "UDP" or test.get("reverse") != int(direction == "dl")
                or test.get("blksize") != UDP_PAYLOAD_BYTES):
            raise PolicyBlocked("Unexpected traffic direction/protocol")
        try:
            receiver = receiver_summary(server_raw if direction == "ul" else client_raw)
        except ReceiverWindowBlocked as exc:
            if direction == "dl":
                try:
                    exc.diagnostic["serverSender"] = sender_window_diagnostic(sender_summary(server_raw))
                except PolicyBlocked:
                    pass
            raise
        sender = sender_summary(client_raw if direction == "ul" else server_raw)
        if not duration - 2 <= receiver["seconds"] <= duration + 3:
            raise PolicyBlocked("Incomplete receiver measurement window")
        return {"binding": binding, "receiverPodUid": receiver_uid, "endpoint": endpoint, "port": port,
                "direction": direction, "startedAt": started, "finishedAt": time.time(), "durationSeconds": duration,
                "offeredTargetMbps": offered_mbps, "receivedMbps": receiver["bits_per_second"] / 1_000_000,
                "offeredObservedMbps": sender["bits_per_second"] / 1_000_000,
                "receivedBytes": receiver["bytes"], "packets": receiver["packets"], "lostPackets": receiver["lost_packets"],
                "client": client_raw, "server": server_raw, "source": "native-iperf3-receiver"}
