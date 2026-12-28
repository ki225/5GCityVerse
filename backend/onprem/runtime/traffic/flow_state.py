"""Read-only QoS flow view of one demand's PDU session, from the UE agent status.

QoS flows, 5QI and GFBR/MFBR: TS 23.501 §5.7. The status socket and its counters are local, not 3GPP.
"""
import ipaddress
import json

from backend.onprem.domain.evidence.registration import BINARY, SOCKET
from backend.onprem.runtime.resources.bootstrap_workloads import ready_pod

_RATES = ('gfbrUplinkKbps', 'gfbrDownlinkKbps', 'mfbrUplinkKbps', 'mfbrDownlinkKbps')


def _count(value, high=2 ** 64 - 1):
    if type(value) is not int or not 0 <= value <= high:
        raise ValueError('Invalid UE QoS value')
    return value


def status_command(context):
    """(argv, seconds) of the read-only status call, run inside the UE container."""
    # Local policy: a background read never waits the whole commissioned control timeout.
    timeout_ms = min(context.bootstrap_commission.registration.control_timeout_ms, 2000)
    return ((BINARY, 'ue-control', 'status', '--socket', SOCKET, '--timeout-ms', str(timeout_ms)),
            timeout_ms / 1000 + 1)


def flow_state(context, row, raw):
    """Parse one status reply. Never raises on bad or missing data: anything unproven is status 'unknown'.

    uplinkPackets are cumulative packets the UE marked for that QFI, not delivery or throughput.
    An unmodified session reports its installed establishment table, also with zero counts.
    A reply without QoS, or without an installed table, is 'unknown'.
    """
    reason = 'ue_pod_unavailable'
    try:
        cache, commission = context.kube_cache, context.bootstrap_commission
        name, uid, session = row['podName'], row['podUid'], row['pduSessionId']
        if not ready_pod(cache, 'Pod', name, uid):
            raise ValueError('UE Pod is not ready')
        supi = next(b.supi for b in commission.bindings if b.ue_id == row['ueId'])
        reason = 'ue_read_failed'
        native = json.loads(raw)
        # exec addresses the Pod by name, so the UID (checked above, after the read) must still match.
        reason = 'ue_binding_changed'
        if (native['supi'] != supi
                or native['sessionState'] != 'active' or native['nextPduSessionId'] != session
                or native['incarnation'] != row['sessionKey']['generation']
                or ipaddress.IPv4Address(native['ueIp']) != ipaddress.IPv4Address(row['ueIp'])):
            raise ValueError('PDU session binding changed')
        if (native.get('registrationState') != 'registered' or row['sessionKey'].get('ueId') != row['ueId']
                or row['sessionKey'].get('pduSessionId') != session):
            raise ValueError('Identity changed')
        if not native.get('qos'):
            return dict(status='unknown', source='ue-agent', sessionId=session, flows=None,
                        reason='ue_reports_no_qos')
        reason = 'ue_qos_invalid'
        qos = native['qos']
        default = _count(qos['defaultQfi'], 63)
        if not default:
            raise ValueError('No QoS table installed')
        reported = {_count(f['qfi'], 63): f for f in qos['flows']}
        if len(reported) != len(qos['flows']) or 0 in reported:
            raise ValueError('Invalid QFI table')
        reported.setdefault(default, {})
        packets = qos['uplinkPackets']  # The UE omits zero counters.
        flows = [dict(
            qfi=qfi, fiveQi=_count(flow['fiveQi'], 255) if 'fiveQi' in flow else None,
            uplinkPackets=_count(packets.get(str(qfi), 0)),
            **{key: _count(flow[key]) for key in _RATES if key in flow},
        ) for qfi, flow in sorted(reported.items())]
        return dict(status='observed', source='ue-agent', sessionId=session, defaultQfi=default, flows=flows)
    except Exception:  # The error text may hold SUPI or addresses.
        return dict(status='unknown', source='ue-agent', sessionId=None, defaultQfi=None, flows=None,
                    reason=reason)
