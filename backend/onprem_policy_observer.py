"""Fixed-scope AF_PACKET observer, disabled unless explicitly constructed enabled.

No payloads are retained/exported, no subprocesses/setns/host paths. Linux
NET_RAW in the existing UPF network namespace is the only capture capability.
Internal registration/capture API is not an HTTP mutation endpoint. The caller
must durably register its intent before supplying a registration, start capture
before N5 POST, and serialize the sole target/control experiment.

Wire definitions: https://github.com/free5gc/pfcp/tree/main/pfcpType
(SDFFilter.go, MBR.go, UEIPAddress.go), and
https://github.com/wmnsk/go-pfcp/blob/main/ie/ie.go. Only the observed fixed profile
subset is accepted; unknown optional SDF formats fail closed, not approximated.
Tunnel decoding is likewise fixed: IPv4 F-TEID without CH/CHID, GTP-U/UDP/IPv4
Outer Header Creation, raw ``internet`` Network Instance, and the captured
precedence 23. IPv6, FQDN Network Instance and other nested IEs are unsupported.
"""
from collections import Counter
from array import array
from copy import deepcopy
import hashlib
import hmac
import ipaddress
import math
import os
import selectors
import socket
import struct
import threading
import time


class CaptureBlocked(RuntimeError):
    pass


def need(condition, reason):
    if not condition:
        raise CaptureBlocked(reason)


def namespace_inode():
    return os.stat("/proc/self/ns/net").st_ino


def tlvs(data):
    result, offset = {}, 0
    while offset < len(data):
        need(offset + 4 <= len(data), "Truncated PFCP IE header")
        kind, size = struct.unpack_from("!HH", data, offset)
        offset += 4
        need(offset + size <= len(data), "Truncated PFCP IE value")
        result.setdefault(kind, []).append(data[offset:offset + size])
        offset += size
    return result


def one(values, kind, width=None):
    rows = values.get(kind, [])
    need(len(rows) == 1, "Missing or duplicated PFCP IE")
    need(width is None or len(rows[0]) == width, "Invalid PFCP IE width")
    return rows[0]


def integer(values, kind, width):
    return int.from_bytes(one(values, kind, width), "big")


def sdf(data):
    need(len(data) >= 4 and data[:2] == b"\x01\x00", "Unsupported SDF flags")
    size = int.from_bytes(data[2:4], "big")
    need(0 < size <= 256 and len(data) == size + 4, "Invalid SDF length")
    try:
        return data[4:].decode("ascii")
    except UnicodeError:
        raise CaptureBlocked("Non-ASCII SDF") from None


def network_instance(values):
    need(one(values, 22) == b"internet", "Only captured raw internet Network Instance is supported")
    return "internet"


def fteid(data):
    # free5gc FTEID: V4 flag, big-endian TEID, IPv4; no CH/CHID or IPv6.
    need(len(data) == 9 and data[0] == 1, "Unsupported F-TEID format")
    teid = int.from_bytes(data[1:5], "big")
    need(teid > 0, "Invalid F-TEID")
    return {"teid": teid, "ip": str(ipaddress.IPv4Address(data[5:]))}


def outer_header(data):
    # free5gc serializes the description little-endian, TEID big-endian.
    need(len(data) == 10 and data[:2] == b"\x01\x00", "Unsupported Outer Header Creation format")
    teid = int.from_bytes(data[2:6], "big")
    need(teid > 0, "Invalid Outer Header Creation TEID")
    return {"teid": teid, "ip": str(ipaddress.IPv4Address(data[6:]))}


def pfcp(data, *, profile_id=None):
    need(profile_id in (None, 'audio-1mbps-embb-bidir10s-v2'), 'Unknown PFCP profile')
    need(len(data) >= 8, "Truncated PFCP header")
    flags, kind, length = struct.unpack_from("!BBH", data)
    need(flags >> 5 == 1 and not flags & 0x1c, "Unsupported PFCP header")
    need(length + 4 == len(data), "PFCP length mismatch")
    session = bool(flags & 1)
    offset = 16 if session else 8
    need(len(data) >= offset, "Truncated PFCP session header")
    values = tlvs(data[offset:])
    result = {"messageType": kind, "seid": str(int.from_bytes(data[4:12], "big")) if session else None,
              "sequence": int.from_bytes(data[12:15] if session else data[4:7], "big")}
    if kind not in (52, 53):
        return result
    need(session, "Session modification requires SEID")
    if kind == 53:
        result["cause"] = integer(values, 19, 1)
        return result
    fseid = one(values, 57)
    need(len(fseid) == 13 and fseid[0] == 2 and fseid[9:] == ipaddress.IPv4Address("172.22.4.10").packed,
         "Fixed SMF IPv4 F-SEID required")
    result["cpSeid"] = str(int.from_bytes(fseid[1:9], "big"))
    need(int(result["cpSeid"]) > 0, "Invalid SMF F-SEID")
    # Do not interpret generic updates or replacement as this verified create.
    need(set(values) <= {57, 1, 3, 7}, "Unsupported or foreign policy modification IE")
    pdrs, qers, fars = [], [], []
    for raw in values.get(1, []):
        row = tlvs(raw)
        need(set(row) <= {56, 29, 2, 95, 108, 81, 109}, "Unsupported nested PDR IE")
        pdi = tlvs(one(row, 2))
        need(set(pdi) <= {20, 21, 22, 93, 23}, "Unsupported nested PDI IE")
        ip = one(pdi, 93)
        need(len(ip) == 5 and ip[0] in (2, 6), "IPv4-only PDI required")
        source = integer(pdi, 20, 1)
        need(source in (0, 1), "Unexpected PFCP source interface")
        need(ip[0] == (2 if source == 0 else 6), "UE IP source/destination flag mismatch")
        if source == 0:
            tunnel = fteid(one(pdi, 21))
            need(one(row, 95, 1) == b"\x00", "Fixed GTP-U/UDP/IPv4 Outer Header Removal required")
        else:
            need(21 not in pdi and 95 not in row, "Downlink PDR must not carry an uplink tunnel/removal")
            tunnel = None
        urrs = row.get(81, [])
        need(len(urrs) <= 2 and all(len(value) == 4 for value in urrs), "Unsupported URR reference shape")
        qid = integer(row, 109, 4)
        pdrs.append({"id": integer(row, 56, 2), "qerId": qid, "farId": integer(row, 108, 4),
                     "precedence": integer(row, 29, 4), "sourceInterface": source,
                     "ip": str(ipaddress.IPv4Address(ip[1:])), "flow": sdf(one(pdi, 23)),
                     "networkInstance": network_instance(pdi), "fteid": tunnel,
                     "urrIds": [int.from_bytes(value, "big") for value in urrs]})
    for raw in values.get(7, []):
        row = tlvs(raw)
        need(set(row) <= {109, 25, 26, 27, 124}, "Unsupported nested QER IE")
        rates = {}
        for key, name in ((26, "mbrKbps"), (27, "gbrKbps")):
            raw_rate = one(row, key, 10)
            rates[name] = {"ul": int.from_bytes(raw_rate[:5], "big"), "dl": int.from_bytes(raw_rate[5:], "big")}
        qers.append({"id": integer(row, 109, 4), "qfi": integer(row, 124, 1),
                     "gate": integer(row, 25, 1), **rates})
    for raw in values.get(3, []):
        row = tlvs(raw)
        need(set(row) <= {108, 44, 4}, "Unsupported nested FAR IE")
        forwarding = tlvs(one(row, 4))
        need(set(forwarding) <= {42, 22, 84}, "Unsupported forwarding parameter IE")
        destination = integer(forwarding, 42, 1)
        need(destination in (0, 1), "Unexpected FAR destination interface")
        if destination == 0:
            tunnel = outer_header(one(forwarding, 84))
        else:
            need(84 not in forwarding, "Core-side forwarding must not create a GTP header")
            tunnel = None
        fars.append({"id": integer(row, 108, 4), "action": integer(row, 44, 1),
                     "destinationInterface": destination, "networkInstance": network_instance(forwarding),
                     "outerHeaderCreation": tunnel})
    result.update(pdrs=pdrs, qers=qers, fars=fars)
    pairs = 2 if profile_id is not None else 1
    need(len(pdrs) <= 2 * pairs and len(qers) <= pairs and len(fars) <= 2 * pairs, "PFCP policy cardinality exceeds fixed scope")
    return result


def ipv4_udp(data):
    need(len(data) >= 20 and data[0] >> 4 == 4, "Invalid IPv4 header")
    ihl = (data[0] & 15) * 4
    total = int.from_bytes(data[2:4], "big")
    need(20 <= ihl <= total <= len(data), "Truncated IPv4 packet")
    need(int.from_bytes(data[6:8], "big") & 0x3fff == 0, "Fragmented IPv4 unsupported")
    if data[9] != 17:
        return None
    need(ihl + 8 <= total, "Truncated UDP header")
    sport, dport, size = struct.unpack_from("!HHH", data, ihl)
    need(size >= 8 and ihl + size == total, "Truncated or invalid UDP length")
    return {"src": str(ipaddress.IPv4Address(data[12:16])), "dst": str(ipaddress.IPv4Address(data[16:20])),
            "sport": sport, "dport": dport, "udpBytes": size, "payload": data[ihl + 8:total]}


def gtp(data):
    need(len(data) >= 8 and data[0] >> 5 == 1 and data[0] & 0x10 and data[1] == 255, "Unsupported GTP-U packet")
    need(int.from_bytes(data[2:4], "big") + 8 == len(data), "Truncated GTP-U packet")
    teid, offset, qfi = int.from_bytes(data[4:8], "big"), 8, None
    if data[0] & 7:
        need(len(data) >= 12, "Truncated GTP optional header")
        next_header, offset = data[11], 12
        need(bool(data[0] & 4) or next_header == 0, "GTP extension flag mismatch")
        steps = 0
        while next_header:
            steps += 1
            need(steps <= 8 and offset < len(data), "Invalid GTP extension chain")
            size = data[offset] * 4
            need(size >= 4 and offset + size <= len(data), "Truncated GTP extension")
            need(next_header == 0x85 and qfi is None, "Unsupported or repeated GTP extension")
            qfi = data[offset + 2] & 63
            next_header, offset = data[offset + size - 1], offset + size
    return teid, qfi, ipv4_udp(data[offset:])


def registration(value):
    value = deepcopy(value)
    fields = {"actionId", "tokenSha256", "podUid", "epoch", "netns", "receiverPodUid", "target", "control", "expiresAt"}
    need(set(value) in (fields, fields | {'profileId'}), "Registration schema mismatch")
    if 'profileId' in value:
        need(value['profileId'] == 'audio-1mbps-embb-bidir10s-v2', 'Unknown observer profile')
    for key in ("actionId", "podUid", "epoch", "receiverPodUid"):
        need(isinstance(value[key], str) and 1 <= len(value[key]) <= 200, "Invalid registration identity")
    need(isinstance(value["tokenSha256"], str) and len(value["tokenSha256"]) == 64 and all(c in "0123456789abcdef" for c in value["tokenSha256"]), "Invalid capability digest")
    need(type(value["netns"]) is int and value["netns"] > 0, "Invalid network namespace")
    need(type(value["expiresAt"]) in (int, float) and math.isfinite(value["expiresAt"]), "Invalid expiry")
    for role in ("target", "control"):
        row = value[role]
        need(set(row) == {"ip", "seid", "ulTeid", "dlTeid"}, "Invalid UE registration")
        need(ipaddress.IPv4Address(row["ip"]) in ipaddress.IPv4Network("10.101.0.0/21"), "Only fixed eMBB subnet allowed")
        need(isinstance(row["seid"], str) and row["seid"].isdigit() and 0 < int(row["seid"]) < 2**64, "Invalid SEID")
        need(all(type(row[k]) is int and 0 < row[k] < 2**32 for k in ("ulTeid", "dlTeid")), "Invalid TEID")
    need(value["target"]["ip"] != value["control"]["ip"] and value["target"]["seid"] != value["control"]["seid"], "Target/control must be disjoint")
    return value


class Observation:
    """Bounded accumulator: metadata only, no UDP payload leaves consume()."""
    def __init__(self, registered, started, duration=30, max_packets=100000, *, per_packet=False):
        self.registered = registration(registered)
        need(type(duration) is int and 1 <= duration <= 60, "Capture duration bound")
        need(type(max_packets) is int and 1 <= max_packets <= 100000, "Capture packet bound")
        self.started, self.deadline, self.max_packets = started, started + duration, max_packets
        self.count, self.last, self.transactions, self.counts = 0, {}, {}, Counter()
        self.events = array("d")  # Six numeric fields/packet: <= 4.8 MB at hard limit.
        self.error = None
        self.finished = None
        self.packet_metadata = [] if per_packet else None

    def consume(self, interface, frame, stamp, wire_length=None):
        try:
            self._consume(interface, frame, stamp, wire_length)
        except (CaptureBlocked, ValueError, TypeError, IndexError, struct.error):
            self.error = "Malformed, foreign, incomplete or uncorrelated packet observation"
            raise CaptureBlocked(self.error) from None

    def _consume(self, interface, frame, stamp, wire_length):
        need(self.error is None and self.finished is None, "Capture already failed or sealed")
        need(interface in {"n4", "n3", "n6"}, "Unowned interface")
        need(type(stamp) in (int, float) and math.isfinite(stamp) and self.started <= stamp <= self.deadline,
             "Packet outside registered capture window")
        need(stamp >= self.last.get(interface, self.started), "Packet timestamp regressed")
        self.last[interface] = stamp
        self.count += 1
        need(self.count <= self.max_packets and len(frame) <= 65535, "Capture budget exhausted")
        need(wire_length is None or wire_length == len(frame), "Capture truncation")
        need(len(frame) >= 14, "Truncated Ethernet frame")
        if frame[12:14] == b"\x08\x06":  # ARP is not policy evidence.
            return
        need(frame[12:14] == b"\x08\x00", "Unsupported EtherType")
        packet = ipv4_udp(frame[14:])
        if packet is None:
            return
        if interface == "n4":
            if packet["sport"] != 8805 or packet["dport"] != 8805:
                return
            need({packet["src"], packet["dst"]} == {"172.22.4.10", "172.22.4.21"}, "Foreign PFCP peer")
            message = pfcp(packet["payload"], profile_id=self.registered.get('profileId'))
            if message["messageType"] not in (52, 53):
                return
            need(len(self.transactions) < 32 or message["sequence"] in self.transactions, "PFCP transaction bound")
            row = self.transactions.setdefault(message["sequence"], {})
            kind = "request" if message["messageType"] == 52 else "response"
            need((kind == "request") == (packet["src"] == "172.22.4.10"), "PFCP direction mismatch")
            expected_seid = self.registered["target"]["seid"] if kind == "request" else row.get("request", {}).get("message", {}).get("cpSeid")
            need(message["seid"] == expected_seid, "Unowned PFCP session mutation or missing request")
            if kind in row:
                need(row[kind]["message"] == message, "Conflicting PFCP retransmission")
                return
            row[kind] = {"message": message, "at": stamp,
                         "n4": {"sourceIp": packet["src"], "destinationIp": packet["dst"],
                                "sourcePort": packet["sport"], "destinationPort": packet["dport"]}}
            return
        teid, qfi, outer_peer = None, None, None
        if interface == "n3":
            if packet["dport"] != 2152:
                return
            need({packet["src"], packet["dst"]} == {"172.22.31.10", "172.22.31.20"}, "Foreign N3 peer")
            need(packet["sport"] == 2152, "Unexpected N3 source port")
            outer_peer = (packet["src"], packet["dst"])
            teid, qfi, packet = gtp(packet["payload"])
            if packet is None:
                return
        v2 = self.registered.get('profileId') == 'audio-1mbps-embb-bidir10s-v2'
        ports = {packet["sport"], packet["dport"]} & ({5201, 5202, 5203, 5204} if v2 else {5201, 5202})
        if not ports:
            return
        need(len(ports) == 1, "Ambiguous test flow")
        port = next(iter(ports))
        role = "target" if port in (5201, 5203) else "control"
        direction = "ul" if packet["dport"] == port else "dl"
        if v2:
            need(direction == ('ul' if port in (5201, 5202) else 'dl'), 'Fixed direction-specific receiver port mismatch')
        ue = self.registered[role]
        expected = (ue["ip"] if interface == "n3" else "172.22.61.10", "172.22.61.20")
        need((packet["src"], packet["dst"]) == (expected if direction == "ul" else expected[::-1]), "Foreign traffic on registered port")
        if interface == "n3":
            need(outer_peer == (("172.22.31.20", "172.22.31.10") if direction == "ul"
                               else ("172.22.31.10", "172.22.31.20")), "N3 outer and inner directions disagree")
            need(teid == ue["ulTeid" if direction == "ul" else "dlTeid"], "N3 TEID ownership mismatch")
        # 100ms bins bound memory independently of packet count; payload gone.
        bucket = int((stamp - self.started) * 10)
        self.counts[(interface, role, direction, bucket, qfi)] += 1
        need(len(self.counts) <= 8192, "Capture metadata memory bound")
        self.events.extend((stamp, 3 if interface == "n3" else 6, 1 if role == "target" else 2,
                            0 if direction == "ul" else 1, qfi or 0, packet["udpBytes"]))
        if self.packet_metadata is not None:
            self.packet_metadata.append({"captureIndex": self.count, "timestamp": stamp,
                "interface": interface, "role": role, "direction": direction, "protocol": "UDP",
                "ueIp": ue["ip"] if interface == "n3" else None,
                "sourceIp": packet["src"], "sourcePort": packet["sport"],
                "destinationIp": packet["dst"], "destinationPort": packet["dport"],
                "receiverIp": "172.22.61.20", "receiverPort": port, "teid": teid, "qfi": qfi})

    def finish(self, ended, drops):
        try:
            result = self._finish(ended, drops)
            self.finished = ended
            return result
        except (CaptureBlocked, ValueError, TypeError, KeyError):
            self.error = "Capture finalization failed; no evidence may be reused"
            raise CaptureBlocked(self.error) from None

    def accepted_transactions(self, *, complete=False):
        """Validate authentic matched PFCP without sealing ongoing capture.

        A checkpoint is not final completeness, native installation or effect.
        Later errors/drops/identity changes still invalidate the sealed result.
        """
        need(self.error is None and self.finished is None, "Capture is not active")
        transactions = []
        for sequence, row in self.transactions.items():
            if not complete and set(row) != {"request", "response"}:
                continue
            need(set(row) == {"request", "response"}, "Incomplete PFCP transaction")
            request, response = row["request"], row["response"]
            need(request["at"] < response["at"] and response["message"]["cause"] == 1, "PFCP transaction rejected/out of order")
            pdrs, qers, fars = request["message"]["pdrs"], request["message"]["qers"], request["message"]["fars"]
            ue_ip = self.registered["target"]["ip"]
            v2 = self.registered.get('profileId') == 'audio-1mbps-embb-bidir10s-v2'
            # v1: actual gen12 seq9 fixture. v2: official source expectation,
            # NOT commissioned: two MediaSubComponents, one FlowInfo per PCC.
            # SMF forces 'out' but does not swap endpoint addresses.
            flows = ({f'permit out 17 from {ue_ip} to 172.22.61.20 5201',
                      f'permit out 17 from 172.22.61.20 5203 to {ue_ip}'} if v2 else
                     {f"permit out 17 from 172.22.61.20 5201 to {ue_ip}"})
            count = 4 if v2 else 2
            need(len(pdrs) == count and len(qers) == len(flows)
                 and len({p['id'] for p in pdrs}) == count
                 and len({q['id'] for q in qers}) == len(flows)
                 and len({q['qfi'] for q in qers}) == len(flows), 'Unverified policy rule shape')
            need(all(q['gate'] == 0 and 1 <= q['qfi'] <= 63 for q in qers), 'Unverified policy gate/QFI')
            if not v2:
                need(all(q['mbrKbps'] == q['gbrKbps'] == {'ul': 1024, 'dl': 1024} for q in qers),
                     'Unverified v1 policy rate')
            need({p['flow'] for p in pdrs} == flows
                 and all(p['ip'] == ue_ip and (v2 or p['precedence'] == 23)
                         and p['networkInstance'] == 'internet' for p in pdrs),
                 'Policy classifier does not match registered target')
            used_qers, groups = set(), []
            for flow in sorted(flows):
                pair = [p for p in pdrs if p['flow'] == flow]
                need(len(pair) == 2 and {p['sourceInterface'] for p in pair} == {0, 1}
                     and len({p['qerId'] for p in pair}) == 1, 'PCC direction pair mismatch')
                qid = pair[0]['qerId']
                need(qid in {q['id'] for q in qers} and qid not in used_qers, 'PCC/QER ownership mismatch')
                used_qers.add(qid)
                if v2:
                    need(len({p['precedence'] for p in pair}) == 1,
                         'PCC pair precedence mismatch')
                    direction = 'ul' if flow.startswith(f'permit out 17 from {ue_ip} ') else 'dl'
                    # PCF df6c0daa updateQosInMedSubComp: only active direction
                    # normalized to 1024 Kbps; opposite MBR retains "1 Mbps".
                    # SMF 2232d299 BitRateTokbps: Mbps=>1000, empty GBR=>0.
                    # This exact source expectation remains uncommissioned.
                    qer = next(q for q in qers if q['id'] == qid)
                    opposite = 'dl' if direction == 'ul' else 'ul'
                    need(qer['mbrKbps'] == {direction: 1024, opposite: 1000}
                         and qer['gbrKbps'] == {direction: 1024, opposite: 0},
                         'Unverified directional v2 policy rate')
                    groups.append({'direction': direction, 'flowDescription': flow,
                        'precedence': pair[0]['precedence'],
                        'ueIp': ue_ip, 'receiverIp': '172.22.61.20',
                        'receiverPort': 5201 if direction == 'ul' else 5203, 'protocol': 'UDP',
                        'qerId': qid, 'qfi': next(q['qfi'] for q in qers if q['id'] == qid),
                        'pdrIds': sorted(p['id'] for p in pair), 'farIds': sorted(p['farId'] for p in pair)})
            if v2:
                # PCF df6c0daa: handleMediaSubComponent:80,122 inserts each PCC
                # before the next map iteration; getAvailablePrecedence:1249-1259.
                # Caller MUST independently prove a clean pre-create baseline:
                # these wire values neither attest nor rewrite that baseline.
                # Go map iteration does not bind UL/DL to allocation order.
                need({g['precedence'] for g in groups} == {23, 24},
                     'Unverified clean-baseline v2 precedence')
            need(len(fars) == count and len({f['id'] for f in fars}) == count
                 and {f["id"] for f in fars} == {p["farId"] for p in pdrs}
                 and all(f["action"] == 2 for f in fars), "Unproven PDR/FAR linkage")
            need(all(next(f for f in fars if f["id"] == p["farId"])["destinationInterface"] == 1 - p["sourceInterface"] for p in pdrs), "FAR direction mismatch")
            need(all(p['fteid'] == {'teid': self.registered['target']['ulTeid'], 'ip': '172.22.31.10'}
                     for p in pdrs if p['sourceInterface'] == 0)
                 and all(next(f for f in fars if f['id'] == p['farId'])['outerHeaderCreation'] ==
                         {'teid': self.registered['target']['dlTeid'], 'ip': '172.22.31.20'}
                         for p in pdrs if p['sourceInterface'] == 1)
                 and all(f["networkInstance"] == "internet" for f in fars), "Policy F-TEID/FAR tunnel does not match registered target")
            transactions.append({"sequence": request['message']['sequence'],
                "responseSequence": response['message']['sequence'], "cause": response['message']['cause'],
                "operation": "SESSION_MODIFICATION", "seid": self.registered["target"]["seid"],
                "requestAt": request["at"], "responseAt": response["at"], "newPdrIds": sorted(p["id"] for p in pdrs),
                "newQerIds": sorted(q['id'] for q in qers), "pdrs": pdrs, "qers": qers, "fars": fars,
                **({'profileId': self.registered['profileId'], 'profileCommissioned': False,
                    # Original decoded correlation metadata, not raw payload.
                    # Mandatory for new v2 consumers; never backfill old records.
                    'cpSeid': request['message']['cpSeid'], 'responseSeid': response['message']['seid'],
                    'requestN4': deepcopy(request['n4']), 'responseN4': deepcopy(response['n4']),
                    'policyEffectClaimed': False, 'classifiers': sorted(groups, key=lambda g: g['direction'])} if v2 else
                   {'classifier': {"ueIp": ue_ip, "receiverIp": "172.22.61.20", "receiverPort": 5201, "protocol": "UDP"}})})
        return transactions

    def _finish(self, ended, drops):
        need(self.finished is None, "Capture already sealed")
        need(self.error is None and self.started <= ended <= self.deadline + 1, "Capture failed or exceeded time budget")
        need(set(drops) == {"n3", "n4", "n6"} and all(type(v) is int and v == 0 for v in drops.values()), "Packet loss statistics absent/nonzero")
        transactions = self.accepted_transactions(complete=True)
        return {"actionId": self.registered["actionId"], "upfPodUid": self.registered["podUid"], "upfEpoch": self.registered["epoch"],
                "netns": self.registered["netns"], "expectedReceiverPodUid": self.registered["receiverPodUid"],
                "startedAt": self.started, "finishedAt": ended, "source": "native-af-packet",
                "kernelDrops": drops, "pfcpTransactions": transactions, "packetsObserved": self.count,
                **({"packets": deepcopy(self.packet_metadata)} if self.packet_metadata is not None else {}),
                "bins": [{"interface": k[0], "role": k[1], "direction": k[2], "bucket100ms": k[3], "qfi": k[4], "packets": v}
                         for k, v in self.counts.items()]}

    def flow_windows(self, windows):
        """Internal provider query; target/control simultaneous UL5s then DL5s.

        Counts use exact kernel timestamps, not approximate bucket boundaries.
        Caller separately proves fresh receiver UID and actual receiver records.
        """
        need(self.error is None and self.finished is not None and isinstance(windows, list) and len(windows) == 2, "Sealed capture and two fixed traffic phases required")
        ul, dl = windows
        need(ul.get("direction") == "ul" and dl.get("direction") == "dl", "Fixed UL then DL ordering required")
        result = []
        for window in windows:
            start, end = window.get("startedAt"), window.get("finishedAt")
            need(type(start) in (int, float) and type(end) in (int, float)
                 and self.started <= start < end <= self.finished and abs(end - start - 5) < 1e-6, "Fixed five-second phase required")
            need(ul["finishedAt"] <= dl["startedAt"], "UL/DL phases overlap")
            counts = Counter()
            for offset in range(0, len(self.events), 6):
                stamp, interface, role, direction, _, _ = self.events[offset:offset + 6]
                if start <= stamp < end and int(direction) == (0 if window["direction"] == "ul" else 1):
                    counts[(int(interface), int(role))] += 1
            need(all(counts[(i, r)] > 0 for i in (3, 6) for r in (1, 2)), "Missing target/control N3/N6 flow")
            result.append({**window, "counts": {role: {interface: counts[(i, r)] for interface, i in (("n3", 3), ("n6", 6))}
                                               for role, r in (("target", 1), ("control", 2))}})
        return result


class FixedNetnsObserver:
    """Internal provider interface. Register from a durable trusted journal only.

    identity() must read actual local UPF observer epoch/netns and Downward API
    pod UID, not echo registration. Lost process state yields no evidence.
    No network listener is provided until authentication/deployment review.
    """
    def __init__(self, identity, *, enabled=False, socket_factory=socket.socket, clock=time.time, monotonic=time.monotonic):
        self.identity, self.enabled, self.socket_factory, self.clock = identity, enabled, socket_factory, clock
        self.monotonic = monotonic
        self.registrations, self.used, self.lock = {}, set(), threading.Lock()

    def register(self, value):
        value = registration(value)
        with self.lock:
            need(value["actionId"] not in self.registrations and len(self.registrations) < 64, "Registration duplicate/bound")
            self.registrations[value["actionId"]] = value

    def authorize(self, action_id, token):
        need(self.enabled and action_id in self.registrations, "Observer disabled or action unknown")
        value = self.registrations[action_id]
        need(isinstance(token, str) and 32 <= len(token) <= 256, "Invalid capability")
        need(hmac.compare_digest(hashlib.sha256(token.encode()).hexdigest(), value["tokenSha256"]), "Invalid capability")
        need(self.clock() < value["expiresAt"], "Registration expired")
        actual = self.identity()
        need(all(actual.get(k) == value[k] for k in ("podUid", "epoch", "netns")), "UPF UID/epoch changed")
        need(type(actual.get("observedAt")) in (int, float) and 0 <= self.clock() - actual["observedAt"] <= 15,
             "Fresh local native identity required")
        need(namespace_inode() == value["netns"], "Observer is outside owned UPF namespace")
        return value

    def capture(self, action_id, token, *, duration=30, ready=None, windows_reader=None, cancel=None,
                per_packet=False, seal_requested=None, on_ready=None, on_pfcp=None):
        # Caller starts this bounded worker before N5 POST, and waits for its
        # socket-ready event at integration time; never infer readiness by sleep.
        with self.lock:
            value = self.authorize(action_id, token)
            need(not self.used, "Single-use process: replay/overlap prohibited")
            self.used.add(action_id)
        observation = Observation(value, self.clock(), duration, per_packet=per_packet)
        monotonic_deadline = self.monotonic() + duration
        need(observation.deadline <= value["expiresAt"], "Capture exceeds capability expiry")
        selector, sockets, drops = selectors.DefaultSelector(), {}, {}
        checkpointed = set()
        sealed_at = None
        def receive(sock, interface):
            data, ancillary, flags, _ = sock.recvmsg(65535, 128)
            need(not flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC), "Socket capture truncated")
            stamps = [struct.unpack("@ll", value) for level, kind, value in ancillary if level == socket.SOL_SOCKET and kind == 35 and len(value) == struct.calcsize("@ll")]
            need(len(stamps) == 1 and 0 <= stamps[0][1] < 10**9, "Kernel receive timestamp missing")
            stamp = stamps[0][0] + stamps[0][1] / 1e9
            if stamp <= observation.deadline:
                observation.consume(interface, data, stamp)
                if on_pfcp is not None and interface == 'n4':
                    transactions = observation.accepted_transactions()
                    need(len(transactions) <= 1, 'Only one owned policy transaction is supported')
                    for transaction in transactions:
                        if transaction['sequence'] not in checkpointed:
                            on_pfcp(deepcopy(transaction))
                            checkpointed.add(transaction['sequence'])
        try:
            for interface in ("n4", "n3", "n6"):
                sock = self.socket_factory(socket.AF_PACKET, socket.SOCK_RAW, socket.htons(3))
                sockets[interface] = sock
                sock.bind((interface, 0))
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024 * 1024)
                sock.setsockopt(socket.SOL_SOCKET, 35, 1)  # SO_TIMESTAMPNS
                sock.setblocking(False)
                selector.register(sock, selectors.EVENT_READ, interface)
            if ready is not None:
                ready.set()  # Explicit socket-ready barrier before caller N5 POST.
            if on_ready is not None:
                self.authorize(action_id, token)
                on_ready({'startedAt': observation.started, 'deadline': observation.deadline})
            while self.clock() < observation.deadline:
                need(self.monotonic() < monotonic_deadline + .1, "Wall clock regressed during bounded capture")
                need(cancel is None or not cancel.is_set(), "Capture cancelled; incomplete evidence discarded")
                if seal_requested is not None and seal_requested():
                    sealed_at = self.clock()
                    observation.deadline = sealed_at
                    monotonic_deadline = self.monotonic()
                    break
                for key, _ in selector.select(min(.1, max(0, observation.deadline - self.clock()))):
                    receive(key.fileobj, key.data)
            need(seal_requested is None or sealed_at is not None, 'Explicit seal missing before capture deadline')
            # Drain already timestamped in-window packets before statistics;
            # a zero kernel-drop counter alone does not prove an empty queue.
            for interface, sock in sockets.items():
                while True:
                    need(self.clock() <= observation.deadline + 1 and self.monotonic() <= monotonic_deadline + 1, "Capture queue did not drain within bound")
                    try:
                        receive(sock, interface)
                    except BlockingIOError:
                        break
            for interface, sock in sockets.items():
                stats = sock.getsockopt(263, 6, 8)  # SOL_PACKET/PACKET_STATISTICS (v1)
                need(len(stats) == 8, "Packet statistics unavailable")
                _, drops[interface] = struct.unpack("=II", stats)
            self.authorize(action_id, token)
            result = observation.finish(self.clock() if sealed_at is None else sealed_at, drops)
            if seal_requested is not None:
                local = self.identity()
                need(all(local.get(k) == value[k] for k in ('podUid', 'epoch', 'netns'))
                     and type(local.get('observedAt')) in (int, float)
                     and result['finishedAt'] <= local['observedAt'] <= self.clock()
                     and self.clock() - local['observedAt'] <= 15
                     and namespace_inode() == value['netns'], 'Post-drain local identity fence failed')
                result.update(localIdentity=local, queueDrained=True, timestampSource='SCM_TIMESTAMPNS')
            if windows_reader is not None:
                result["flowWindows"] = observation.flow_windows(windows_reader())
            return result
        finally:
            selector.close()
            for sock in sockets.values(): sock.close()
