"""Wire fixture from actual approved gen12 PFCP seq9, no subscriber secrets."""
import hashlib
import ipaddress
import struct
from types import SimpleNamespace

import pytest

from backend.onprem.policy.policy_observer import CaptureBlocked, FixedNetnsObserver, Observation, pfcp, registration


CREATE = bytes.fromhex(
    "233401cf0000000000000002000009c00039000d020000000000000002ac16040a00010098003800020005001d000400000017000200610014000100001500090100000006ac161f0a00160008696e7465726e6574005d0005020a65000200170036010000327065726d6974206f75742031372066726f6d203137322e32322e36312e3230203532303120746f2031302e3130312e302e32005f000100006c00040000000500510004000000010051000400000002006d00040000000500010086003800020006001d00040000001700020054001400010100160008696e7465726e6574005d0005060a65000200170036010000327065726d6974206f75742031372066726f6d203137322e32322e36312e3230203532303120746f2031302e3130312e302e32006c00040000000600510004000000010051000400000002006d00040000000500030022006c000400000005002c00010200040011002a00010100160008696e7465726e657400030030006c000400000006002c0001020004001f002a00010000160008696e7465726e65740054000a01000000001cac161f140007002e006d0004000000050019000100001a000a00000004000000000400001b000a00000004000000000400007c000102")
ACCEPT = bytes.fromhex("213500110000000000000002000009000013000101")
TOKEN = "fixture-capability-" + "a" * 32


def reg():
    return {"actionId": "a1", "tokenSha256": hashlib.sha256(TOKEN.encode()).hexdigest(),
            "podUid": "upf-pod", "epoch": "epoch1", "netns": 99, "receiverPodUid": "receiver-pod", "expiresAt": 200,
            "target": {"ip": "10.101.0.2", "seid": "2", "ulTeid": 6, "dlTeid": 28},
            "control": {"ip": "10.101.0.1", "seid": "1", "ulTeid": 2, "dlTeid": 27}}


def ipudp(payload, src, dst, sport, dport, fragment=0):
    udp = struct.pack("!HHHH", sport, dport, 8 + len(payload), 0) + payload
    ip = struct.pack("!BBHHHBBH4s4s", 0x45, 0, 20 + len(udp), 1, fragment, 64, 17, 0,
                     ipaddress.IPv4Address(src).packed, ipaddress.IPv4Address(dst).packed)
    return ip + udp


def ethernet(ip):
    return b"\x00" * 12 + b"\x08\x00" + ip


def n4(payload, reverse=False):
    src, dst = ("172.22.4.21", "172.22.4.10") if reverse else ("172.22.4.10", "172.22.4.21")
    return ethernet(ipudp(payload, src, dst, 8805, 8805))


def data_packet(interface, role="target", direction="ul", foreign=False):
    value = reg()[role]
    port = 5201 if role == "target" else 5202
    src = value["ip"] if interface == "n3" else "172.22.61.10"
    dst, sport, dport = "172.22.61.20", 45000, port
    if direction == "dl": src, dst, sport, dport = dst, src, dport, sport
    if foreign: src = "10.101.0.9"
    packet = ipudp(b"payload-not-exported", src, dst, sport, dport)
    if interface == "n3":
        teid = value["ulTeid" if direction == "ul" else "dlTeid"]
        gtp = struct.pack("!BBHI", 0x34, 255, len(packet) + 8, teid) + b"\x00\x00\x00\x85\x01\x10\x01\x00" + packet
        src, dst = ("172.22.31.20", "172.22.31.10") if direction == "ul" else ("172.22.31.10", "172.22.31.20")
        packet = ipudp(gtp, src, dst, 2152, 2152)
    return ethernet(packet)


def populated():
    obs = Observation(reg(), 100)
    obs.consume("n4", n4(CREATE), 101)
    obs.consume("n4", n4(ACCEPT, True), 102)
    for stamp, direction in ((104, "ul"), (109, "dl")):
        for interface in ("n3", "n6"):
            for role in ("target", "control"):
                obs.consume(interface, data_packet(interface, role, direction), stamp)
    return obs


def test_authentic_pfcp_fixture_maps_exact_policy():
    parsed = pfcp(CREATE)
    assert [p["id"] for p in parsed["pdrs"]] == [5, 6]
    assert [p["qerId"] for p in parsed["pdrs"]] == [5, 5]
    assert {p["sourceInterface"] for p in parsed["pdrs"]} == {0, 1}
    assert len({p["flow"] for p in parsed["pdrs"]}) == 1
    assert parsed["qers"][0]["mbrKbps"] == {"ul": 1024, "dl": 1024}
    assert parsed["pdrs"][0]["fteid"] == {"teid": 6, "ip": "172.22.31.10"}
    assert parsed["pdrs"][1]["fteid"] is None
    assert parsed["fars"][0]["outerHeaderCreation"] is None
    assert parsed["fars"][1]["outerHeaderCreation"] == {"teid": 28, "ip": "172.22.31.20"}
    assert all(row["networkInstance"] == "internet" for row in parsed["pdrs"] + parsed["fars"])
    assert pfcp(ACCEPT)["cause"] == 1


def replace_ie(data, path, change):
    """Mutate one nested captured IE, keeping every enclosing wire length valid."""
    wanted, occurrence = path[0]
    output, offset, seen, changed = bytearray(), 0, 0, False
    while offset < len(data):
        kind, size = struct.unpack_from("!HH", data, offset)
        raw = data[offset + 4:offset + 4 + size]
        offset += 4 + size
        if kind == wanted:
            if seen == occurrence:
                raw = replace_ie(raw, path[1:], change) if len(path) > 1 else change(raw)
                changed = True
            seen += 1
        if raw is not None:
            output.extend(struct.pack("!HH", kind, len(raw)) + raw)
    assert changed
    return bytes(output)


@pytest.mark.parametrize("case", ["ul_teid", "ul_local_ip", "ul_flags", "ul_missing", "ul_width",
    "dl_teid", "dl_remote_ip", "dl_description", "dl_missing", "dl_width", "dl_fteid",
    "ul_outer_header", "ul_dnn", "dl_dnn", "ul_far_dnn", "dl_far_dnn", "ue_ip_direction",
    "outer_removal", "missing_removal", "foreign_pdi", "foreign_qer", "foreign_forward", "precedence"])
def test_mutated_pfcp_tunnel_dnn_and_interface_profile_cannot_be_owned(case):
    pdr, far = (1, 0), (3, 0)
    path, change = None, None
    if case.startswith("ul_") and case in {"ul_teid", "ul_local_ip", "ul_flags", "ul_missing", "ul_width"}:
        path = [pdr, (2, 0), (21, 0)]
        change = {"ul_teid": lambda raw: raw[:1] + (999).to_bytes(4, "big") + raw[5:],
                  "ul_local_ip": lambda raw: raw[:5] + ipaddress.IPv4Address("172.22.31.99").packed,
                  "ul_flags": lambda raw: b"\x05" + raw[1:], "ul_missing": lambda _: None,
                  "ul_width": lambda raw: raw + b"\x00"}[case]
    elif case in {"dl_teid", "dl_remote_ip", "dl_description", "dl_missing", "dl_width"}:
        path = [(3, 1), (4, 0), (84, 0)]
        change = {"dl_teid": lambda raw: raw[:2] + (999).to_bytes(4, "big") + raw[6:],
                  "dl_remote_ip": lambda raw: raw[:6] + ipaddress.IPv4Address("172.22.31.99").packed,
                  "dl_description": lambda raw: b"\x02\x00" + raw[2:], "dl_missing": lambda _: None,
                  "dl_width": lambda raw: raw + b"\x00"}[case]
    elif case == "dl_fteid":
        path, change = [(1, 1), (2, 0)], lambda raw: raw + bytes.fromhex("001500090100000006ac161f0a")
    elif case == "ul_outer_header":
        path, change = [far, (4, 0)], lambda raw: raw + bytes.fromhex("0054000a01000000001cac161f14")
    elif case in {"ul_dnn", "dl_dnn", "ul_far_dnn", "dl_far_dnn"}:
        parent = (3, int(case.startswith("dl"))) if "far" in case else (1, int(case.startswith("dl")))
        path = [parent, (4 if "far" in case else 2, 0), (22, 0)]
        change = lambda _: b"intranet"
    elif case == "ue_ip_direction":
        path, change = [pdr, (2, 0), (93, 0)], lambda raw: b"\x06" + raw[1:]
    elif case in {"outer_removal", "missing_removal"}:
        path, change = [pdr, (95, 0)], (lambda _: None) if case == "missing_removal" else (lambda _: b"\x01")
    elif case.startswith("foreign"):
        path = {"foreign_pdi": [pdr, (2, 0)], "foreign_qer": [(7, 0)], "foreign_forward": [far, (4, 0)]}[case]
        change = lambda raw: raw + struct.pack("!HH", 999, 0)
    elif case == "precedence":
        path, change = [pdr, (29, 0)], lambda _: bytes(4)
    body = replace_ie(CREATE[16:], path, change)
    packet = CREATE[:2] + (len(body) + 12).to_bytes(2, "big") + CREATE[4:16] + body
    obs = Observation(reg(), 100)
    with pytest.raises(CaptureBlocked):
        obs.consume("n4", n4(packet), 101)
        obs.consume("n4", n4(ACCEPT, True), 102)
        obs.finish(110, dict(n3=0, n4=0, n6=0))


@pytest.mark.parametrize("role", ["target", "control"])
@pytest.mark.parametrize("direction", ["ul", "dl"])
def test_outer_n3_direction_must_match_inner_direction_and_tunnel(role, direction):
    packet = bytearray(data_packet("n3", role, direction))
    packet[26:30], packet[30:34] = packet[30:34], packet[26:30]
    obs = Observation(reg(), 100)
    with pytest.raises(CaptureBlocked): obs.consume("n3", bytes(packet), 101)
    with pytest.raises(CaptureBlocked): obs.finish(110, dict(n3=0, n4=0, n6=0))


def test_actual_protocol_transaction_and_fixed_phase_counts_no_payload():
    obs = populated()
    result = obs.finish(113, dict(n3=0, n4=0, n6=0))
    assert result["pfcpTransactions"][0]["newPdrIds"] == [5, 6]
    assert "payload-not-exported" not in str(result)
    assert TOKEN not in str(result)
    counts = obs.flow_windows([{"direction": "ul", "startedAt": 103, "finishedAt": 108},
                               {"direction": "dl", "startedAt": 108, "finishedAt": 113}])
    assert counts[0]["counts"] == {"target": {"n3": 1, "n6": 1}, "control": {"n3": 1, "n6": 1}}


@pytest.mark.parametrize("data", [b"", CREATE[:8], CREATE[:-1], CREATE + b"x", CREATE[:16] + b"\x00", CREATE.replace(b"\x00\x17\x00\x36", b"\x00\x17\xff\xff", 1)])
def test_malformed_pfcp_fails_closed(data):
    with pytest.raises(CaptureBlocked): pfcp(data)


@pytest.mark.parametrize("case", ["fragment", "truncated", "foreign", "teid", "clock", "interface", "budget"])
def test_capture_negative_packets(case):
    obs = Observation(reg(), 100, max_packets=1)
    frame, stamp, interface = data_packet("n3"), 101, "n3"
    if case == "fragment":
        frame = ethernet(ipudp(b"x", "10.101.0.2", "172.22.61.20", 45000, 5201, fragment=0x2000))
        interface = "n6"
    if case == "truncated": frame = frame[:-1]
    if case == "foreign": frame = data_packet("n3", foreign=True)
    if case == "teid":
        frame = bytearray(frame); frame[46:50] = (999).to_bytes(4, "big"); frame = bytes(frame)
    if case == "clock": stamp = 99
    if case == "interface": interface = "eth0"
    if case == "budget": obs.consume("n3", frame, 100)
    with pytest.raises(CaptureBlocked): obs.consume(interface, frame, stamp)
    with pytest.raises(CaptureBlocked): obs.finish(110, dict(n3=0, n4=0, n6=0))


@pytest.mark.parametrize("drops", [{}, {"n3": 0, "n4": 1, "n6": 0}, {"n3": False, "n4": 0, "n6": 0}])
def test_actual_zero_drop_statistics_required(drops):
    with pytest.raises(CaptureBlocked): populated().finish(112, drops)


def test_unanswered_or_rejected_pfcp_not_installation():
    obs = Observation(reg(), 100)
    obs.consume("n4", n4(CREATE), 101)
    with pytest.raises(CaptureBlocked): obs.finish(110, dict(n3=0, n4=0, n6=0))
    obs = Observation(reg(), 100)
    obs.consume("n4", n4(CREATE), 101)
    rejected = ACCEPT[:-1] + b"\x48"
    obs.consume("n4", n4(rejected, True), 102)
    with pytest.raises(CaptureBlocked): obs.finish(110, dict(n3=0, n4=0, n6=0))


def test_unrelated_modification_ie_cannot_hide_in_owned_transaction():
    wire = bytearray(CREATE + struct.pack("!HH", 10, 0))
    wire[2:4] = (len(wire) - 4).to_bytes(2, "big")
    with pytest.raises(CaptureBlocked): pfcp(bytes(wire))


def test_timestamp_regression_and_snaplen_truncation_latch_failure():
    for mode in ("time", "snaplen"):
        obs = Observation(reg(), 100)
        frame = data_packet("n3")
        obs.consume("n3", frame, 102)
        with pytest.raises(CaptureBlocked):
            obs.consume("n3", frame, 101 if mode == "time" else 103, len(frame) + 1 if mode == "snaplen" else None)
        with pytest.raises(CaptureBlocked): obs.finish(110, dict(n3=0, n4=0, n6=0))


def test_identity_auth_disabled_unknown_and_replay(monkeypatch):
    actual = {**reg(), "observedAt": 100}
    observer = FixedNetnsObserver(lambda: actual, clock=lambda: 100)
    observer.register(reg())
    with pytest.raises(CaptureBlocked): observer.authorize("a1", TOKEN)
    observer.enabled = True
    monkeypatch.setattr("backend.onprem.policy.policy_observer.namespace_inode", lambda: 99)
    assert observer.authorize("a1", TOKEN)["actionId"] == "a1"
    with pytest.raises(CaptureBlocked): observer.authorize("unknown", TOKEN)
    with pytest.raises(CaptureBlocked): observer.authorize("a1", "b" * 48)
    with pytest.raises(CaptureBlocked): observer.register(reg())
    actual["epoch"] = "changed"
    with pytest.raises(CaptureBlocked): observer.authorize("a1", TOKEN)


@pytest.mark.parametrize("field,value", [("netns", True), ("expiresAt", float("nan")), ("tokenSha256", "x" * 64)])
def test_registration_rejects_unbounded_or_invalid_inputs(field, value):
    data = reg(); data[field] = value
    with pytest.raises(CaptureBlocked): registration(data)


def test_failed_finalization_cannot_be_relabelled_zero_drop():
    obs = populated()
    with pytest.raises(CaptureBlocked): obs.finish(113, dict(n3=1, n4=0, n6=0))
    with pytest.raises(CaptureBlocked): obs.finish(113, dict(n3=0, n4=0, n6=0))


def test_receiver_windows_need_observed_capture_coverage():
    obs = populated(); obs.finish(112, dict(n3=0, n4=0, n6=0))
    with pytest.raises(CaptureBlocked):
        obs.flow_windows([{"direction": "ul", "startedAt": 103, "finishedAt": 108},
                          {"direction": "dl", "startedAt": 108, "finishedAt": 113}])


@pytest.mark.parametrize("case", ["success", "drop", "epoch", "truncation", "no_timestamp"])
def test_socket_capture_reads_real_stats_drains_and_closes(monkeypatch, case):
    import backend.onprem.policy.policy_observer as module
    clock, sockets = [100.0], []
    monkeypatch.setattr(module, "namespace_inode", lambda: 99)
    monkeypatch.setattr(module.socket, "AF_PACKET", 17, raising=False)
    monkeypatch.setattr(module.socket, "MSG_TRUNC", 32, raising=False)
    monkeypatch.setattr(module.socket, "MSG_CTRUNC", 8, raising=False)
    class Socket:
        def __init__(self, *_):
            self.closed, self.stats_read, self.options = False, False, []
            sockets.append(self)
        def bind(self, binding):
            self.interface = binding[0]
            self.queue = [(n4(CREATE), 100.1), (n4(ACCEPT, True), 100.4)] if self.interface == "n4" else [(data_packet(self.interface), 100.2)]
        def setsockopt(self, *args): self.options.append(args)
        def setblocking(self, value): assert value is False
        def recvmsg(self, *_):
            if not self.queue: raise BlockingIOError()
            frame, stamp = self.queue.pop(0)
            ancillary = [(module.socket.SOL_SOCKET, 35, struct.pack("@ll", int(stamp), round((stamp % 1) * 10**9)))]
            if case == "no_timestamp": ancillary = []
            return frame, ancillary, 32 if case == "truncation" else 0, None
        def getsockopt(self, *args):
            assert args == (263, 6, 8)
            self.stats_read = True
            return struct.pack("=II", 2, 1 if case == "drop" and self.interface == "n3" else 0)
        def close(self): self.closed = True
    class Selector:
        def __init__(self): self.keys = []
        def register(self, sock, _, interface): self.keys.append(SimpleNamespace(fileobj=sock, data=interface))
        def select(self, _):
            clock[0] = 101
            return [(key, 1) for key in self.keys]
        def close(self): pass
    monkeypatch.setattr(module.selectors, "DefaultSelector", Selector)
    identity = lambda: {**reg(), "observedAt": clock[0], "epoch": "changed" if case == "epoch" and clock[0] > 100 else "epoch1"}
    observer = FixedNetnsObserver(identity, enabled=True, socket_factory=Socket, clock=lambda: clock[0])
    observer.register(reg())
    event = SimpleNamespace(set=lambda: None)
    if case == "success":
        result = observer.capture("a1", TOKEN, duration=1, ready=event)
        assert result["pfcpTransactions"][0]["cause"] == 1
        assert result["kernelDrops"] == dict(n3=0, n4=0, n6=0)
        assert all(s.stats_read and not s.queue for s in sockets)
        with pytest.raises(CaptureBlocked): observer.capture("a1", TOKEN, duration=1)
    else:
        with pytest.raises(CaptureBlocked): observer.capture("a1", TOKEN, duration=1, ready=event)
    assert len(sockets) == 3 and all(s.closed for s in sockets)
