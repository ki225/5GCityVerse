"""Read-only gtp5g kernel state exporter for one UPF network namespace.

Wire ABI: free5gc/go-gtp5gnl v1.6.1 attr_pdr.go/attr_far.go and
gtp5g v0.9.14/v0.10.1/v0.10.2 src/genl/genl_{pdr,far}.c. No PFCP log inference or replay.
FAR emission: https://github.com/free5gc/gtp5g/blob/v0.10.1/src/genl/genl_far.c
This file intentionally uses only stdlib so it can be mounted as a sidecar.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import ipaddress
import json
import os
import re
from pathlib import Path
import socket
import struct
import threading
import time
import uuid

SCHEMA = "cityverse.upf/v1"
CMD_GET_PDR, CMD_GET_FAR, CMD_GET_QER = 7, 8, 9
NLM_F_REQUEST, NLM_F_DUMP, NLM_F_DUMP_INTR = 1, 0x300, 0x10
NLMSG_ERROR, NLMSG_DONE, NLMSG_OVERRUN = 2, 3, 4


class ObservationError(RuntimeError):
    pass


def utc():
    return datetime.now(timezone.utc).isoformat()


def aligned(length):
    return (length + 3) & ~3


def attributes(payload: bytes):
    """Decode Linux nlattr TLVs, including nested flag and u64 pad attrs."""
    result = defaultdict(list)
    offset = 0
    while offset < len(payload):
        if len(payload) - offset < 4:
            raise ObservationError("Truncated netlink attribute header")
        size, kind = struct.unpack_from("=HH", payload, offset)
        if size < 4 or offset + size > len(payload) or offset + aligned(size) > len(payload):
            raise ObservationError("Invalid netlink attribute length")
        result[kind & 0x3fff].append(payload[offset + 4:offset + size])
        offset += aligned(size)
    return dict(result)


def single(attrs, key, default=None):
    values = attrs.get(key, [])
    if len(values) > 1:
        raise ObservationError("Duplicate singleton netlink attribute")
    return values[0] if values else default


def number(attrs, key, width, required=False):
    value = single(attrs, key)
    if value is None:
        if required:
            raise ObservationError("Required kernel rule field missing")
        return None
    if len(value) != width:
        raise ObservationError("Kernel rule integer width mismatch")
    return int.from_bytes(value, byteorder=os.sys.byteorder)


def ipv4(value):
    if value is None:
        return None
    if len(value) != 4:
        raise ObservationError("Kernel IPv4 address width mismatch")
    return str(ipaddress.IPv4Address(value))


def decode_pdr(payload):
    a = attributes(payload)
    if any(len(value) != 4 for value in a.get(10, [])):
        raise ObservationError("Invalid PDR QER identifier width")
    pdi = attributes(single(a, 5, b""))
    fteid = attributes(single(pdi, 2, b""))
    return {"id": number(a, 3, 2, True), "seid": number(a, 11, 8, True),
            "farId": number(a, 7, 4, True), "ip": ipv4(single(pdi, 1)),
            "qerIds": [int.from_bytes(value, os.sys.byteorder) for value in a.get(10, [])],
            "ulTeid": number(fteid, 1, 4), "upfAddress": ipv4(single(fteid, 2))}


def decode_far(payload):
    a = attributes(payload)
    param = attributes(single(a, 5, b""))
    creation = attributes(single(param, 1, b""))
    action = single(a, 4)
    # gtp5g supports old one-byte and current two-byte Apply Action encodings.
    if action is None or len(action) not in {1, 2}:
        raise ObservationError("Invalid FAR Apply Action")
    return {"id": number(a, 3, 4, True), "seid": number(a, 7, 8, True),
            "action": int.from_bytes(action, os.sys.byteorder),
            "dlTeid": number(creation, 2, 4), "gnbAddress": ipv4(single(creation, 3)),
            "description": number(creation, 1, 2), "port": number(creation, 4, 2)}


def decode_qer(payload):
    """Official gtp5g 0.9.14/0.10.1/0.10.2 QER ABI; bit rates are kilobits/sec.

    Readback is installation evidence, never a claim of packet enforcement.
    """
    a = attributes(payload)
    def rate(key):
        fields = attributes(single(a, key, b""))
        return {direction: (number(fields, high, 4, True) << 8) | number(fields, low, 1, True)
                for direction, high, low in (("ul", 1, 2), ("dl", 3, 4))}
    related = single(a, 12, b"")
    if len(related) % 2:
        raise ObservationError("Invalid QER related PDR array")
    return {"id": number(a, 3, 4, True), "seid": number(a, 13, 8, True),
            "gate": number(a, 4, 1, True), "qfi": number(a, 9, 1, True),
            "mbrKbps": rate(5), "gbrKbps": rate(6),
            "pdrIds": sorted(struct.unpack("=" + "H" * (len(related) // 2), related))}


def decode_messages(datagram: bytes, sequence: int, family: int, port_id: int):
    offset, bodies, done = 0, [], False
    while offset < len(datagram):
        if len(datagram) - offset < 16:
            raise ObservationError("Truncated netlink message")
        size, kind, flags, seq, pid = struct.unpack_from("=IHHII", datagram, offset)
        if size < 16 or offset + size > len(datagram):
            raise ObservationError("Invalid netlink message length")
        if seq != sequence or pid not in {0, port_id}:
            raise ObservationError("Unexpected netlink sequence/port; replay rejected")
        if flags & NLM_F_DUMP_INTR or kind == NLMSG_OVERRUN:
            raise ObservationError("Kernel state dump was interrupted")
        body = datagram[offset + 16:offset + size]
        if done:
            raise ObservationError("Unexpected message after netlink completion")
        if kind == NLMSG_ERROR:
            if len(body) < 4 or struct.unpack_from("=i", body)[0] != 0:
                raise ObservationError("Kernel rejected state query")
        elif kind == NLMSG_DONE:
            if body and (len(body) < 4 or struct.unpack_from("=i", body)[0] != 0):
                raise ObservationError("Kernel dump completion reported an error")
            done = True
        elif kind == family:
            bodies.append(body)
        else:
            raise ObservationError("Unexpected netlink message family")
        offset += aligned(size)
    return bodies, done


class Netlink:
    """Only GET family/GET links/GET PDR/GET FAR requests are constructed."""
    def __init__(self, protocol, factory=socket.socket):
        if not hasattr(socket, "AF_NETLINK"):
            raise ObservationError("Linux AF_NETLINK is required")
        self.sock = factory(socket.AF_NETLINK, socket.SOCK_RAW, protocol)
        self.sock.settimeout(3)
        self.sock.bind((0, 0))
        self.port_id = self.sock.getsockname()[0]
        self.sequence = int.from_bytes(os.urandom(3), "little")

    def close(self):
        self.sock.close()

    def request(self, kind, body, dump=True, response_kind=None):
        self.sequence += 1
        flags = NLM_F_REQUEST | (NLM_F_DUMP if dump else 0)
        self.sock.sendto(struct.pack("=IHHII", 16 + len(body), kind, flags, self.sequence, self.port_id) + body, (0, 0))
        result = []
        total_bytes = 0
        deadline = time.monotonic() + 4
        while time.monotonic() < deadline:
            data, _, msg_flags, peer = self.sock.recvmsg(1024 * 1024)
            if peer[0] != 0 or msg_flags & socket.MSG_TRUNC:
                raise ObservationError("Truncated/non-kernel netlink reply")
            total_bytes += len(data)
            if total_bytes > 32 * 1024 * 1024:
                raise ObservationError("Kernel dump exceeded bounded size")
            records, done = decode_messages(data, self.sequence, response_kind or kind, self.port_id)
            result.extend(records)
            if done or (not dump and records):
                return result
        raise ObservationError("Kernel dump did not complete")

    def family(self):
        name = b"gtp5g\0"
        attr = struct.pack("=HH", len(name) + 4, 2) + name
        attr += b"\0" * (aligned(len(attr)) - len(attr))
        rows = self.request(16, struct.pack("=BBH", 3, 1, 0) + attr, dump=False)
        if len(rows) != 1 or len(rows[0]) < 4:
            raise ObservationError("gtp5g generic-netlink family unavailable")
        return number(attributes(rows[0][4:]), 1, 2, True)


class KernelReader:
    def __init__(self, interface="upfgtp"):
        self.interface = interface

    def qos_readback(self):
        """Read the module-wide switch; no configuration or write fallback."""
        with Path('/proc/gtp5g/qos').open('rb') as handle:
            raw = handle.read(65)
        if len(raw) > 64 or re.fullmatch(rb'QoS Enable: [01]\n?', raw) is None:
            raise ObservationError('Malformed gtp5g QoS readback')
        return raw.decode('ascii').rstrip('\n')

    def identity(self):
        """Dump replies omit interface IDs: require exactly one gtp5g device."""
        try:
            version = Path("/sys/module/gtp5g/version").read_text().strip().removeprefix("v")
        except OSError:
            raise ObservationError("gtp5g kernel module version is unavailable") from None
        # v0.10.2 changes the add-rule error/lock paths; the generic-netlink
        # PDR/FAR/QER dump emitters and attribute IDs are unchanged from v0.10.1.
        if version not in {"0.9.14", "0.10.1", "0.10.2"}:
            raise ObservationError("Unsupported gtp5g module version; expected 0.9.14, 0.10.1 or 0.10.2")
        route = Netlink(0)  # NETLINK_ROUTE
        try:
            rows = route.request(18, struct.pack("=BBHiII", 0, 0, 0, 0, 0, 0), response_kind=16)
        finally:
            route.close()
        links = []
        for row in rows:
            if len(row) < 16:
                raise ObservationError("Truncated rtnetlink link")
            a = attributes(row[16:])
            info = attributes(single(a, 18, b""))
            if single(info, 1, b"").rstrip(b"\0") != b"gtp5g":
                continue
            links.append((single(a, 3, b"").rstrip(b"\0").decode(), struct.unpack_from("=i", row, 4)[0]))
        if len(links) != 1 or links[0][0] != self.interface:
            raise ObservationError("UPF namespace must contain exactly one expected gtp5g interface")
        return {"interface": links[0][0], "interfaceIndex": links[0][1], "moduleVersion": version,
                "bootId": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                "netns": os.readlink("/proc/self/ns/net")}

    def dump(self):
        genl = Netlink(16)  # NETLINK_GENERIC
        try:
            family = genl.family()
            pdr = genl.request(family, struct.pack("=BBH", CMD_GET_PDR, 0, 0))
            far = genl.request(family, struct.pack("=BBH", CMD_GET_FAR, 0, 0))
            qer = genl.request(family, struct.pack("=BBH", CMD_GET_QER, 0, 0))
        finally:
            genl.close()
        if any(len(row) < 4 for row in pdr + far + qer):
            raise ObservationError("Truncated generic-netlink header")
        return {"pdrs": sorted((decode_pdr(row[4:]) for row in pdr), key=lambda item: (item["seid"], item["id"])),
                "fars": sorted((decode_far(row[4:]) for row in far), key=lambda item: (item["seid"], item["id"])),
                "qers": sorted((decode_qer(row[4:]) for row in qer), key=lambda item: (item["seid"], item["id"]))}


def join_rules(snapshot, upf, interface_index, observed_at):
    pdrs, fars = snapshot["pdrs"], snapshot["fars"]
    for rules in (pdrs, fars):
        ids = [(row["seid"], row["id"]) for row in rules]
        if len(ids) != len(set(ids)) or any(not row["seid"] for row in rules):
            raise ObservationError("Ambiguous or zero kernel PFCP session identity")
    far_by_id = {(row["seid"], row["id"]): row for row in fars}
    groups = defaultdict(list)
    for pdr in pdrs:
        groups[pdr["seid"]].append(pdr)
    for far in fars:
        groups.setdefault(far["seid"], [])
    sessions, residuals = [], []
    for seid, rules in groups.items():
        ips = {rule["ip"] for rule in rules if rule["ip"]}
        ul = [rule for rule in rules if rule["ulTeid"]]
        dl = [rule for rule in rules if not rule["ulTeid"] and rule["ip"]]
        reason = None
        if len(ips) != 1 or len(ul) != 1 or len(dl) != 1:
            reason = "incomplete_or_ambiguous_pdr_pair"
        else:
            uplink_far = far_by_id.get((seid, ul[0]["farId"]))
            downlink_far = far_by_id.get((seid, dl[0]["farId"]))
            # FORW only: DROP/BUFF/DUPL are not an established forwarding path.
            if not uplink_far or not downlink_far or any(far["action"] != 2 for far in (uplink_far, downlink_far)):
                reason = "missing_or_nonforwarding_far"
            elif (uplink_far["dlTeid"] is not None or not downlink_far["dlTeid"]
                  or not downlink_far["gnbAddress"] or downlink_far["gnbAddress"] == "0.0.0.0"
                  or downlink_far["port"] != 2152 or downlink_far["description"] != 0x100
                  or not ul[0]["upfAddress"] or ul[0]["upfAddress"] == "0.0.0.0"):
                reason = "incomplete_gtpu_forwarding_parameters"
            else:
                sessions.append({"upf": upf, "pfcpSeid": str(seid), "ip": next(iter(ips)),
                                 "uplinkTeid": ul[0]["ulTeid"], "downlinkTeid": downlink_far["dlTeid"],
                                 "upfAddress": ul[0]["upfAddress"], "gnbAddress": downlink_far["gnbAddress"],
                                 "interfaceIndex": interface_index, "observedAt": observed_at,
                                 "evidence": "kernel-installed-pdr-far"})
        if reason:
            residuals.append({"pfcpSeid": str(seid), "ip": next(iter(ips)) if len(ips) == 1 else None, "reason": reason})
    for field in ("ip", "uplinkTeid"):
        if any(count > 1 for count in Counter(row[field] for row in sessions).values()):
            raise ObservationError("Conflicting kernel UE address or uplink tunnel")
    return sessions, residuals


class UpfCollector:
    def __init__(self, upf, reader=None, max_snapshot_seconds=5, *, policy_evidence=False, pod_uid=None):
        if upf not in {"upf-embb", "upf-urllc", "upf-mmtc", "upf-v2x"}:
            raise ValueError("Unknown on-prem UPF identity")
        self.upf, self.reader = upf, reader or KernelReader()
        if type(policy_evidence) is not bool:
            raise ValueError("Policy evidence opt-in must be boolean")
        if policy_evidence and (not isinstance(pod_uid, str) or not re.fullmatch(
                r'[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}', pod_uid)):
            raise ValueError("Policy evidence requires canonical Downward API Pod UID")
        self.policy_evidence, self.pod_uid = policy_evidence, pod_uid
        self.max_snapshot_seconds = max_snapshot_seconds
        self.instance = str(uuid.uuid4())
        self.lock = threading.Lock()

    def collect(self):
        result = {"schemaVersion": SCHEMA, "available": False, "upf": self.upf,
                  "source": "gtp5g-netlink", "observedAt": None, "epoch": None,
                  "sessions": [], "residuals": [], "pdrs": [], "qers": [], "errors": []}
        result['qosObservation'] = {'available': False, 'source': '/proc/gtp5g/qos',
            'scope': 'kernel-module', 'readback': None, 'enabled': None,
            'observedAt': None, 'epoch': None, 'errors': ['Kernel snapshot unavailable']}
        if self.policy_evidence:
            result['policyEvidence'] = {'available': False, 'podUid': self.pod_uid,
                'podUidSource': 'configured-downward-api-unattested', 'requiresKubernetesUidFence': True,
                'selectedPdrClaimed': False, 'observedAt': None, 'epoch': None, 'fars': []}
        with self.lock:
            started = time.monotonic()
            try:
                before = self.reader.identity()
                qos_first, qos_error = self._observe_qos()
                first = self.reader.dump()
                second = self.reader.dump()
                qos_second, qos_second_error = self._observe_qos()
                after = self.reader.identity()
                if before != after or first != second:
                    raise ObservationError("Kernel rules or network namespace changed during observation")
                if time.monotonic() - started > self.max_snapshot_seconds:
                    raise ObservationError("Kernel observation exceeded freshness budget")
                observed = utc()
                sessions, residuals = join_rules(second, self.upf, before["interfaceIndex"], observed)
                qers = second.get("qers", [])
                ids = [(row["seid"], row["id"]) for row in qers]
                if len(ids) != len(set(ids)) or any(not row["seid"] for row in qers):
                    raise ObservationError("Ambiguous or zero kernel QER identity")
                pdr_ids = {(row["seid"], row["id"]) for row in second["pdrs"]}
                for row in qers:
                    if not row["pdrIds"] or any((row["seid"], pdr) not in pdr_ids for pdr in row["pdrIds"]):
                        residuals.append({"pfcpSeid": str(row["seid"]), "qerId": row["id"], "reason": "orphan_qer"})
                result.update(available=True, observedAt=observed, sessions=sessions, residuals=residuals,
                              pdrs=second["pdrs"],
                              qers=[dict(row, pfcpSeid=str(row["seid"]), netns=before["netns"],
                                         interfaceIndex=before["interfaceIndex"], observedAt=observed) for row in qers],
                              moduleVersion=before.get("moduleVersion"), netns=before["netns"],
                              epoch=f"{before['bootId']}:{before['netns']}:{before['interfaceIndex']}:{self.instance}",
                              interfaceIndex=before["interfaceIndex"])
                qos_error = qos_error or qos_second_error
                if not qos_error and qos_first != qos_second:
                    qos_error = 'gtp5g QoS readback changed during observation'
                if qos_error:
                    result['qosObservation']['errors'] = [qos_error]
                else:
                    result['qosObservation'].update(available=True, readback=qos_second,
                        enabled=qos_second == 'QoS Enable: 1', observedAt=observed,
                        epoch=result['epoch'], errors=[])
                if self.policy_evidence:
                    # Exact references in one stable kernel snapshot, NOT proof
                    # that a packet matched a PDR. Extra-PDR ambiguity above is
                    # retained. The future consumer must independently fence
                    # this selfreported UID against live Kubernetes Pod UIDs.
                    result['policyEvidence'].update(available=True, observedAt=observed,
                        epoch=result['epoch'], netns=before['netns'], interfaceIndex=before['interfaceIndex'],
                        fars=[dict(row, pfcpSeid=str(row['seid']),
                            relatedPdrIds=sorted(pdr['id'] for pdr in second['pdrs']
                                if pdr['seid'] == row['seid'] and pdr['farId'] == row['id']))
                            for row in second['fars']])
            except (ObservationError, OSError, ValueError, KeyError, TypeError) as exc:
                result["errors"] = [str(exc) if isinstance(exc, ObservationError) else "Kernel observation failed"]
        return result

    def _observe_qos(self):
        reader = getattr(self.reader, 'qos_readback', None)
        if not callable(reader):
            return None, 'gtp5g QoS reader unavailable'
        try:
            value = reader()
            if value not in ('QoS Enable: 0', 'QoS Enable: 1'):
                raise ObservationError('Malformed gtp5g QoS readback')
            return value, None
        except (OSError, ObservationError, UnicodeError):
            return None, 'gtp5g QoS readback unavailable or malformed'


def handler_for(collector):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/v1/upf-state":
                self.send_error(404)
                return
            result = collector.collect()
            body = json.dumps(result).encode()
            self.send_response(200 if result["available"] else 503)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass
    return Handler


def create_servers(collector, host, port, loopback=False):
    """Bind all requested sockets before serving; never widen to Multus NICs."""
    servers = []
    try:
        primary = ThreadingHTTPServer((host, port), handler_for(collector))
        servers.append(primary)
        if loopback and host not in {"127.0.0.1", "0.0.0.0"}:
            servers.append(ThreadingHTTPServer(("127.0.0.1", primary.server_port), handler_for(collector)))
        return servers
    except OSError:
        for server in servers:
            server.server_close()
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--upf", required=True)
    parser.add_argument("--interface", default="upfgtp")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9081)
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--loopback-listener", action="store_true", help="Also bind IPv4 localhost for kubectl port-forward")
    parser.add_argument("--policy-evidence", action="store_true", help="Opt in to raw FAR evidence; requires POD_UID from Downward API and independent consumer UID fencing")
    args = parser.parse_args()
    collector = UpfCollector(args.upf, KernelReader(args.interface),
                             policy_evidence=args.policy_evidence, pod_uid=os.environ.get('POD_UID'))
    if args.once:
        result = collector.collect()
        print(json.dumps(result))
        raise SystemExit(0 if result["available"] else 2)
    servers = create_servers(collector, args.host, args.port, args.loopback_listener)
    for server in servers[1:]:
        threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        servers[0].serve_forever()
    finally:
        for server in servers[1:]:
            server.shutdown()
        for server in servers:
            server.server_close()


if __name__ == "__main__":
    main()
