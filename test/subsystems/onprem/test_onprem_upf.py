"""Linux netlink wire-format fixtures based on gtp5g v0.9.14 emitters.

These encode the actual upstream ABI, not captured live network traffic.
Live kernel/module verification is a separate integration gate.
"""
from copy import deepcopy
import json
from pathlib import Path
import socket
import struct
import sys
import threading
import time
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from backend.onprem.integrations.upf import (ObservationError, UpfCollector, attributes, decode_far,
                                decode_messages, decode_pdr, decode_qer, handler_for, join_rules)
from http.server import ThreadingHTTPServer


def attr(kind, body):
    value = struct.pack("=HH", 4 + len(body), kind) + body
    return value + b"\0" * (-len(value) % 4)


def integer(kind, value, fmt="I"):
    return attr(kind, struct.pack("=" + fmt, value))


def pdr_wire(pdr_id, seid=1234, far_id=None, uplink=False, ip="10.101.0.1"):
    # PDR attrs: ID3, PRECEDENCE4, PDI5, FAR7, SEID11.
    pdi = attr(1, socket.inet_aton(ip))
    if uplink:
        pdi += attr(0x8002, integer(1, 0x01020304) + attr(2, socket.inet_aton("172.22.31.10")))
    return (integer(3, pdr_id, "H") + integer(4, 255) + integer(11, seid, "Q")
            + integer(7, far_id or pdr_id) + attr(0x8005, pdi))


def far_wire(far_id, seid=1234, downlink=False, action=2):
    # FAR attrs: ID3, APPLY_ACTION4, FORWARDING_PARAMETER5, SEID7.
    result = integer(3, far_id) + integer(4, action, "H") + integer(7, seid, "Q")
    if downlink:
        creation = integer(1, 0x100, "H") + integer(2, 0x05060708) + attr(3, socket.inet_aton("172.22.31.20")) + integer(4, 2152, "H")
        result += attr(0x8005, attr(0x8001, creation))
    return result


def snapshot():
    return {"pdrs": [decode_pdr(pdr_wire(1, uplink=True)), decode_pdr(pdr_wire(2))],
            "fars": [decode_far(far_wire(1)), decode_far(far_wire(2, downlink=True))]}


def qer_wire():
    rates = integer(1, 0x12345678) + integer(2, 0x9a, "B") + integer(3, 7) + integer(4, 8, "B")
    return (integer(3, 7) + integer(13, 1234, "Q") + integer(4, 0, "B") + integer(9, 2, "B")
            + attr(0x8005, rates) + attr(0x8006, rates) + attr(12, struct.pack("=HH", 1, 2)))


def test_qer_40bit_rate_qfi_gate_and_related_pdr_wire():
    qer = decode_qer(qer_wire())
    assert qer["mbrKbps"] == {"ul": 0x123456789a, "dl": 1800}
    assert qer["pdrIds"] == [1, 2]
    assert (qer["id"], qer["seid"], qer["gate"], qer["qfi"]) == (7, 1234, 0, 2)


def test_qer_readback_is_namespaced_and_orphans_block_clean_state():
    reader = Reader()
    reader.state["qers"] = [decode_qer(qer_wire())]
    result = UpfCollector("upf-embb", reader).collect()
    assert result["available"] and not result["residuals"]
    assert result["qers"][0]["netns"] == "net:[42]"
    assert result["qers"][0]["interfaceIndex"] == 7
    reader.state["pdrs"] = []
    result = UpfCollector("upf-embb", reader).collect()
    assert any(row["reason"] == "orphan_qer" for row in result["residuals"])


def test_duplicate_qer_identity_fails_closed():
    reader = Reader()
    reader.state["qers"] = [decode_qer(qer_wire())] * 2
    result = UpfCollector("upf-embb", reader).collect()
    assert not result["available"] and result["qers"] == []


class Reader:
    def __init__(self):
        self.state = snapshot()
        self.epoch = "net:[42]"
    def identity(self):
        return {"bootId": "boot1", "netns": self.epoch, "interfaceIndex": 7, "interface": "upfgtp"}
    def dump(self):
        return deepcopy(self.state)


def test_upf_timing_slow_and_failure_keep_evidence_shape_and_hide_errors(caplog):
    reader = Reader()
    collector = UpfCollector('upf-embb', reader)
    ordinary = collector.collect()
    assert not [row for row in caplog.records if row.message.startswith('upf_native_timing ')]

    original = reader.dump
    def slow():
        time.sleep(0.51)
        return original()
    reader.dump = slow
    observed = collector.collect()
    rows = [json.loads(row.message.split(' ', 1)[1]) for row in caplog.records
            if row.message.startswith('upf_native_timing ')]
    assert len(rows) == 1 and rows[0]['status'] == 'available'
    assert rows[0]['dump1Ms'] >= 500 and rows[0]['dump2Ms'] >= 500
    assert rows[0]['lockWaitMs'] is not None and rows[0]['wallTimeUnixMs'] > 0
    assert ordinary['available'] == observed['available'] is True
    assert ordinary.keys() == observed.keys() and 'dump1Ms' not in observed

    def failed():
        raise RuntimeError('PRIVATE-KERNEL-DETAIL')
    reader.dump = failed
    with pytest.raises(RuntimeError, match='PRIVATE-KERNEL-DETAIL'):
        collector.collect()
    rows = [json.loads(row.message.split(' ', 1)[1]) for row in caplog.records
            if row.message.startswith('upf_native_timing ')]
    assert len(rows) == 2 and rows[1]['status'] == 'error'
    assert rows[1]['errorType'] == 'UnexpectedError'
    assert 'PRIVATE-KERNEL-DETAIL' not in caplog.text


def test_real_wire_abi_endianness_nested_attrs_and_pairing():
    pdr = decode_pdr(pdr_wire(1, uplink=True))
    far = decode_far(far_wire(2, downlink=True))
    assert pdr["ulTeid"] == 0x01020304
    assert pdr["upfAddress"] == "172.22.31.10"
    assert far["dlTeid"] == 0x05060708
    assert far["port"] == 2152
    sessions, residuals = join_rules(snapshot(), "upf-embb", 7, "observed")
    assert not residuals
    assert sessions[0]["ip"] == "10.101.0.1"
    assert sessions[0]["pfcpSeid"] == "1234"
    assert "supi" not in sessions[0] and "sessionId" not in sessions[0]


POD_UID = '00000000-0000-0000-0000-000000000001'


def test_policy_evidence_default_off_preserves_public_shape():
    result = UpfCollector('upf-embb', Reader(), pod_uid=POD_UID).collect()
    assert result['available'] and 'policyEvidence' not in result and 'fars' not in result


@pytest.mark.parametrize('uid', [None, '', 123, True, 'unknown', POD_UID+' ', POD_UID.upper().replace('00000000', 'AAAAAAAA', 1)])
def test_policy_evidence_rejects_missing_or_noncanonical_uid(uid):
    with pytest.raises(ValueError, match='Pod UID'):
        UpfCollector('upf-embb', Reader(), policy_evidence=True, pod_uid=uid)


def test_policy_evidence_far_actual_abi_same_seid_references_and_no_selection_claim():
    reader = Reader()
    other = snapshot()
    for row in other['pdrs'] + other['fars']: row['seid'] = 4567
    # Different IDs referencing a FAR ID reused in another SEID must not leak
    # across PFCP session identities.
    other['pdrs'][0]['id'] = 9
    other['pdrs'][1]['id'] = 10
    reader.state['pdrs'] += other['pdrs']; reader.state['fars'] += other['fars']
    # Avoid duplicate session IP/UL TEID: intentionally leave this second
    # context as an ambiguous residual while retaining exact raw references.
    other['pdrs'][0]['ulTeid'] = None
    result = UpfCollector('upf-embb', reader, policy_evidence=True, pod_uid=POD_UID).collect()
    assert result['available'] and result['residuals']
    proof = result['policyEvidence']
    assert proof['available'] and proof['observedAt'] == result['observedAt'] and proof['epoch'] == result['epoch']
    assert proof['podUid'] == POD_UID and proof['requiresKubernetesUidFence'] is True
    assert proof['podUidSource'] == 'configured-downward-api-unattested' and proof['selectedPdrClaimed'] is False
    first = next(f for f in proof['fars'] if f['seid'] == 1234 and f['id'] == 2)
    assert first['relatedPdrIds'] == [2] and first['pfcpSeid'] == '1234'
    assert (first['action'], first['dlTeid'], first['gnbAddress'], first['description'], first['port']) == (2, 0x05060708, '172.22.31.20', 0x100, 2152)
    assert next(f for f in proof['fars'] if f['seid'] == 4567 and f['id'] == 1)['relatedPdrIds'] == [9]


def test_policy_evidence_failure_never_exports_partial_far_dump():
    class Broken(Reader):
        def dump(self): raise ObservationError('fixture interrupted kernel dump')
    result = UpfCollector('upf-embb', Broken(), policy_evidence=True, pod_uid=POD_UID).collect()
    assert not result['available'] and not result['policyEvidence']['available']
    assert result['policyEvidence']['fars'] == [] and result['policyEvidence']['observedAt'] is None


def test_policy_evidence_nonforwarding_far_stays_raw_not_established():
    reader = Reader(); reader.state['fars'][1] = decode_far(far_wire(2, downlink=True, action=1))
    result = UpfCollector('upf-embb', reader, policy_evidence=True, pod_uid=POD_UID).collect()
    assert result['sessions'] == [] and result['residuals']
    assert result['policyEvidence']['fars'][1]['action'] == 1


@pytest.mark.parametrize("wire", [b"\0", b"\x03\0\x01\0", b"\x08\0\x01\0\xff", b"\x05\0\x01\0\xff"])
def test_truncated_or_malformed_tlvs_fail(wire):
    with pytest.raises(ObservationError):
        attributes(wire)


def test_duplicate_required_attribute_fails():
    with pytest.raises(ObservationError, match="Duplicate"):
        decode_pdr(pdr_wire(1) + integer(11, 1234, "Q"))


def message(kind, body=b"", seq=42, flags=0, pid=100):
    value = struct.pack("=IHHII", 16 + len(body), kind, flags, seq, pid) + body
    return value + b"\0" * (-len(value) % 4)


def test_multipart_completion_and_wire_payload():
    pdr = struct.pack("=BBH", 7, 0, 0) + pdr_wire(1, uplink=True)
    rows, done = decode_messages(message(31, pdr) + message(3), 42, 31, 100)
    assert done
    assert decode_pdr(rows[0][4:])["seid"] == 1234


@pytest.mark.parametrize("bad", [
    message(31, seq=41), message(31, pid=999), message(31, flags=0x10),
    message(4), message(2, struct.pack("=i", -1)), message(3, struct.pack("=i", -4)),
    message(30), message(3) + message(31), b"too short",
])
def test_replay_interrupted_overrun_error_and_wrong_family_fail(bad):
    with pytest.raises(ObservationError):
        decode_messages(bad, 42, 31, 100)


@pytest.mark.parametrize("change", ["missing_pdr", "missing_far", "drop", "buffer", "zero_teid", "wrong_port", "wrong_description", "missing_ue_ip"])
def test_partial_or_failed_forwarding_rules_never_become_complete(change):
    data = snapshot()
    if change == "missing_pdr": data["pdrs"].pop()
    if change == "missing_far": data["fars"].pop()
    if change == "drop": data["fars"][1]["action"] = 1
    if change == "buffer": data["fars"][1]["action"] = 4
    if change == "zero_teid": data["fars"][1]["dlTeid"] = 0
    if change == "wrong_port": data["fars"][1]["port"] = 9999
    if change == "wrong_description": data["fars"][1]["description"] = 0x200
    if change == "missing_ue_ip":
        for pdr in data["pdrs"]: pdr["ip"] = None
    sessions, residuals = join_rules(data, "upf-embb", 7, "observed")
    assert sessions == []
    assert residuals[0]["pfcpSeid"] == "1234"


def test_current_kernel_deletion_and_restart_never_replay_cached_sessions():
    reader = Reader()
    collector = UpfCollector("upf-embb", reader)
    first = collector.collect()
    assert first["available"] and len(first["sessions"]) == 1
    reader.state = {"pdrs": [], "fars": []}
    reader.epoch = "net:[99]"
    second = collector.collect()
    assert second["available"] and second["sessions"] == second["residuals"] == []
    assert second["epoch"] != first["epoch"]
    third = UpfCollector("upf-embb", reader).collect()
    assert third["epoch"] != second["epoch"]


def test_orphan_far_survives_as_residual():
    reader = Reader()
    reader.state["pdrs"] = []
    result = UpfCollector("upf-embb", reader).collect()
    assert result["available"]
    assert result["sessions"] == []
    assert len(result["residuals"]) == 1


def test_snapshot_change_fails_closed():
    class Changing(Reader):
        def dump(self):
            state = super().dump()
            self.state = {"pdrs": [], "fars": []}
            return state
    result = UpfCollector("upf-embb", Changing()).collect()
    assert not result["available"]
    assert result["sessions"] == []
    assert "changed" in result["errors"][0]


def test_namespace_change_during_dump_fails_closed():
    class Changing(Reader):
        def dump(self):
            self.epoch += "changed"
            return super().dump()
    assert not UpfCollector("upf-embb", Changing()).collect()["available"]


def test_duplicate_ip_across_kernel_sessions_fails_closed():
    reader = Reader()
    second = snapshot()
    for row in second["pdrs"] + second["fars"]: row["seid"] = 1235
    reader.state["pdrs"] += second["pdrs"]
    reader.state["fars"] += second["fars"]
    assert not UpfCollector("upf-embb", reader).collect()["available"]


def test_http_real_read_only_endpoint_no_stale_success_on_kernel_failure():
    reader = Reader()
    collector = UpfCollector("upf-embb", reader)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for(collector))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    url = f"http://127.0.0.1:{server.server_port}/v1/upf-state"
    try:
        with urlopen(url) as response:
            assert response.headers["Cache-Control"] == "no-store"
            assert json.load(response)["available"]
        reader.dump = lambda: (_ for _ in ()).throw(OSError("no kernel module"))
        with pytest.raises(HTTPError) as error:
            urlopen(url)
        assert error.value.code == 503
        assert json.load(error.value)["sessions"] == []
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def test_dual_listener_keeps_same_port_without_wildcard_binding():
    from backend.onprem.integrations.upf import create_servers
    servers = create_servers(UpfCollector("upf-embb", Reader()), "127.0.0.2", 0, True)
    try:
        assert [server.server_address[0] for server in servers] == ["127.0.0.2", "127.0.0.1"]
        assert servers[0].server_port == servers[1].server_port
    finally:
        for server in servers:
            server.server_close()


def test_localhost_listener_does_not_bind_twice():
    from backend.onprem.integrations.upf import create_servers
    servers = create_servers(UpfCollector("upf-embb", Reader()), "127.0.0.1", 0, True)
    try:
        assert len(servers) == 1
    finally:
        servers[0].server_close()
