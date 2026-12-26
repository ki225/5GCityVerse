"""Pure N5 AF data conversion: one started demand row -> AppSessionContext. No I/O.

The caller is the trusted AF. ``row`` must be the server-side scenario row (never browser input)
and ``service`` the commissioned city Service of that row. Target PCF: free5GC.

Spec references: TS 29.514 §4.2.2.2 (initial provisioning of service information), §5.6 (data model).
Everything marked "local policy" is a CityVerse choice, not a 3GPP requirement.
"""
import ipaddress
from urllib.parse import urlsplit

# TS 23.501 §5.7.4, Table 5.7.4-1: resource type of the standardized 5QIs considered here.
GBR_FIVE_QI = {1: True, 2: True, 3: True, 4: True, 7: False, 9: False}

# Local AF application profiles. The PCF authorizes QoS (TS 23.503 §6.1.3.6).
APPLICATIONS = {1: ('voice', 'AUDIO'), 2: ('conference', 'VIDEO'), 3: ('gaming', 'APPLICATION'),
                4: ('stream', 'VIDEO'), 7: ('interactive', 'APPLICATION'), 9: ('data', 'DATA')}
# The session profile uses data media but requests only Session-AMBR (TS 23.503 §6.4).
PROFILE_5QI = {name: qi for qi, (name, _) in APPLICATIONS.items()}
PROFILE_5QI['session'] = PROFILE_5QI['data']

# scenario_job.py runs `iperf3 -u -l 1200`; 8 (UDP) + 20 (IPv4, no options) bytes on top.
_PAYLOAD, _PACKET = 1200, 1228


def _address(value):
    if not isinstance(value, str):
        raise ValueError('An IPv4 address is required')
    address = ipaddress.IPv4Address(value)
    if (address.is_unspecified or address.is_multicast or address.is_loopback or address.is_link_local
            or address.is_reserved):
        raise ValueError(f'Not a usable unicast flow endpoint: {address}')
    return str(address)


def _bit_rate(bps):
    # The installed PFCP QER uses whole kbit/s (TS 29.244 §8.2.8, §8.2.9).
    if bps % 1000:
        raise ValueError('Rate is not representable in whole kbit/s')
    return f'{bps} bps'  # TS 29.571 §5.5.2 BitRate string.


def app_session_context(row, service, notif_uri, *, five_qi=9, gfbr_bps=None, gbr_authorized=False,
                        max_bps=None, supi=None, session_ambr=False):
    """Return the N5 POST body, or raise ValueError when an exact filter or QoS request cannot be made.

    gfbr_bps: {'ul': int, 'dl': int} for exactly the active directions, GBR candidates only.
    """
    if row.get('trafficStopped') or not all(row.get(key) for key in (
            'pduEstablished', 'applicationReady', 'trafficStarted', 'jobStartedAt')):
        raise ValueError('Demand has no started traffic on an established PDU session')
    if row.get('serviceId') != service.id:
        raise ValueError('No QoS profile for this demand service')
    if type(five_qi) is not int or five_qi not in APPLICATIONS:
        raise ValueError(f'5QI {five_qi} is not a candidate for {service.id}')
    application, media_type = APPLICATIONS[five_qi]
    if session_ambr:
        if five_qi != 9 or row.get('direction') != 'bidirectional' or max_bps is None:
            raise ValueError('The session profile needs explicit UL and DL limits')
        application = 'session'

    # Same leg/port selection as ScenarioJob.legs(): `port` is the DL listener for a DL-only demand.
    direction = row.get('direction')
    if direction == 'bidirectional':
        legs = {'ul': row.get('port'), 'dl': row.get('dlPort')}
    elif direction in ('ul', 'dl'):
        legs = {direction: row.get('port')}
    else:
        raise ValueError('Unknown traffic direction')

    # Local policy: GBR is refused unless the caller explicitly authorizes it; a demand's
    # throughput target is never turned into a guaranteed rate.
    if GBR_FIVE_QI[five_qi]:
        if gbr_authorized is not True:
            raise ValueError(f'GBR 5QI {five_qi} is not authorized')
        if not isinstance(gfbr_bps, dict) or set(gfbr_bps) != set(legs):
            raise ValueError('A GBR request needs a GFBR for exactly the active directions')
    elif gfbr_bps is not None:
        raise ValueError('A Non-GBR request cannot carry a GFBR')  # TS 23.501 §5.7.2.5

    offered = row.get('offeredBps')
    if type(offered) is not int or offered <= 0:
        raise ValueError('Demand has no offered rate')
    if max_bps is not None and (not isinstance(max_bps, dict) or set(max_bps) != set(legs)):
        raise ValueError('A maximum is required for each active direction')

    ue, server = _address(row.get('ueIp')), _address(row.get('address'))
    if ue == server:
        raise ValueError('UE and application addresses must differ')
    probe_port = (row.get('echoProfile') or {}).get('port')
    component, flows = {}, {}
    for number, (leg, port) in enumerate(((k, legs[k]) for k in ('ul', 'dl') if k in legs), 1):
        maximum = max_bps[leg] if max_bps else -(-offered * _PACKET // (_PAYLOAD * 1000)) * 1000
        if type(maximum) is not int or not 1000 <= maximum <= 100_000_000:
            raise ValueError(f'Unsupported {leg} maximum rate')
        if type(port) is not int or not 1 <= port <= 65535 or port == probe_port:
            raise ValueError(f'No exact {leg} workload port')
        suffix = 'Ul' if leg == 'ul' else 'Dl'
        # TS 29.514 §5.6.3.2, TS 29.214 §5.3.8: "permit" only, no options;
        # "in" = uplink, "out" = downlink. UDP (17) data only; the TCP iperf control connection on
        # the same port stays unmatched. The UE port is ephemeral, so it is left unspecified.
        description = (f'permit in 17 from {ue} to {server} {port}' if leg == 'ul'
                       else f'permit out 17 from {server} {port} to {ue}')
        # TS 29.514 §5.6.2.8 MediaSubComponent, one per IP flow.
        flows[str(number)] = {'fNum': number, 'fDescs': [description], 'fStatus': 'ENABLED',
                              'marBw' + suffix: _bit_rate(maximum)}
        component['marBw' + suffix] = _bit_rate(maximum)
        if gfbr_bps is not None:
            guaranteed = gfbr_bps[leg]
            if type(guaranteed) is not int or not 0 < guaranteed <= maximum:
                raise ValueError(f'{leg} GFBR must be positive and not exceed MFBR {maximum} bps')
            component['mirBw' + suffix] = _bit_rate(guaranteed)

    uri = urlsplit(notif_uri)
    if uri.scheme not in ('http', 'https') or not uri.hostname or uri.username or uri.password \
            or uri.query or uri.fragment:
        raise ValueError('An explicit AF notification URI is required')
    # TS 29.514 §5.6.2.7 MediaComponent.
    component.update(medCompN=1, medType=media_type, fStatus='ENABLED')
    if not session_ambr:  # The local session profile authorizes only a Session Rule (TS 23.503 §6.4).
        component['medSubComps'] = flows
    # TS 29.514 §5.6.2.3 AppSessionContextReqData: notifUri, suppFeat and one UE address
    # are mandatory; "0" = no optional feature claimed. dnn/sliceInfo narrow the PDU session binding.
    request = {'afAppId': 'cityverse-' + application,
               'notifUri': notif_uri, 'suppFeat': '0', 'ueIpv4': ue, 'dnn': service.dnn,
               'sliceInfo': {'sst': service.sst, **({'sd': service.sd} if service.sd else {})},
               'medComponents': {'1': component}}
    if supi:
        request['supi'] = supi  # Trusted AF only. Never include it in the browser report.
    return {'ascReqData': request}
