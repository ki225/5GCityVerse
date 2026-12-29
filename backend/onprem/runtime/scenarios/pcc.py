"""N5 AF client for dynamic PCC of one started demand, verified against SMF, UE and UPF.

Spec: TS 29.514 §4.2.2/§4.2.3.2/§4.2.4 (create/modify/delete the Individual Application Session Context),
TS 29.500 §5.2.1 (SBI over HTTP/2), TS 23.502 §4.16.5.2 and TS 29.512 §4.2.3 (PCF-initiated SM policy
update), TS 23.502 §4.3.3.2 (PDU Session Modification), TS 29.244 §7.5.4/§7.5.5 (PFCP Session
Modification), TS 23.501 §5.7.1.4-§5.7.1.8 (QoS rules, classification, marking, enforcement).
Local policy, not 3GPP: the private SMF "policy-read" socket phase, the UE agent status, the baseline
comparison, the polling bounds and every refusal below. 'verified' is a control/user plane readback,
never measured throughput.

Contract: the caller holds the 'ue:<id>' resource lock, passes a DemandResources whose row is the
server-side started row, keeps the checkpoint private (it holds SUPI and addresses) and persists it in
`save`, which is awaited before and after each write. Failures raise PccError; its `report` is safe to show.
"""
import asyncio
import ipaddress
import json
import os
import socket
import uuid

import httpx

from backend.onprem.domain.scenarios.n5_app_session import GBR_FIVE_QI, PROFILE_5QI, app_session_context

_BASE = '/npcf-policyauthorization/v1/app-sessions'
# Local bounds. The HTTP timeout exceeds the PCF's 15 s wait for the SMF.
_HTTP_SECONDS, _SETTLE_SECONDS, _POLL_SECONDS = 20, 20, .5
_CHANGED = 'PDU session changed; nothing is written to the new session'


class PccError(RuntimeError):
    def __init__(self, reason, report=None):
        super().__init__(reason)
        self.report = report or _report('failed', reason)


def _report(status, reason, smf=None, native=None):
    """UI-safe view: no SUPI, address, session/PFCP ids or filters."""
    smf, qos = smf or {}, (native or {}).get('qos') or {}
    keys = ('state', 'revision', 'n1Required', 'n1Confirmed', 'n2Required', 'n2Confirmed', 'n4Accepted',
            'upfVerified', 'sessionAmbrKbps', 'upfAmbrKbps')
    fields = ('qfi', 'fiveQi', 'arp', 'precedence', 'direction', 'maxKbps', 'gbrKbps')
    return dict({k: smf.get(k) for k in keys}, status=status, reason=reason, verified=status != 'failed',
                pcfConfirmed=False,  # Set by apply/revoke from PCF GET; says nothing about N1/N2/N4.
                rules=[{k: r.get(k) for k in fields} for r in smf.get('rules') or ()],
                ue={k: qos.get(k) for k in ('sessionAmbr', 'flows', 'uplinkPackets')})


def _qers(smf):
    return sorted((dict(q, pdrIds=sorted(q.get('pdrIds') or ())) for q in smf['nativeQers']),
                  key=lambda q: q['id'])


def _state(smf):
    """Enforced PCC rules, QERs and Session-AMBR, for before/after equality (local; TS 23.501 §5.7.1)."""
    keys = ('id', 'qfi', 'fiveQi', 'arp', 'precedence', 'direction', 'maxKbps', 'gbrKbps', 'flowDescription')
    rules = sorted(({k: r.get(k) for k in keys} for r in smf['rules'] or ()), key=lambda r: r['id'])
    return rules, _qers(smf), smf['sessionAmbrKbps']


def _read_policy(target):
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as client:
        client.settimeout(15)
        client.connect(os.environ['CITYVERSE_MANAGED_QOS_SOCKET'])
        client.send(json.dumps(dict(target, phase='policy-read')).encode())
        raw = client.recv(65536)
    reply = json.loads(raw) if raw else None
    if not isinstance(reply, dict) or not reply:
        raise RuntimeError('Invalid SMF policy readback')
    if reply.get('error'):
        raise RuntimeError('SMF managed QoS: ' + str(reply['error']))
    return reply


def _target(context, row):
    binding = next(b for b in context.bootstrap_commission.bindings if b.ue_id == row['ueId'])
    return dict(identity=dict(supi=binding.supi, sessionId=row['pduSessionId']), ueIp=row['ueIp'])


async def _native(ops, identity):
    row = ops.row
    native = await ops.control('status')
    if ((row['demandId'], row['pduSessionId'], row['ueIp'], row['sessionKey']['generation'])
            != (identity['demandId'], identity['sessionId'], identity['ueIp'], identity['generation'])
            or native['supi'] != identity['supi'] or native['sessionState'] != 'active'
            or native['nextPduSessionId'] != identity['sessionId']
            or native['incarnation'] != identity['generation']
            or str(ipaddress.IPv4Address(native['ueIp'])) != identity['ueIp']):
        raise PccError(_CHANGED)
    return native


async def _smf(ops, epoch=None):
    target = _target(ops.context, ops.row)
    if epoch:  # Pins the read to the SM context of the baseline.
        target['identity']['smContextRef'] = epoch
    smf = await asyncio.to_thread(_read_policy, target)
    if epoch and (smf['smContextRef'] != epoch or smf['establishedEpoch'] != epoch):
        raise PccError(_CHANGED)
    return smf


def _unchanged(smf):
    # A Session-AMBR decision may differ only in its BitRate unit. With no delta,
    # the SMF sends no N1, N2 or N4 modification (TS 23.502 §4.3.3.2).
    return (smf['state'] == 'applied' and smf['rules'] == [] and smf['upfVerified'] is True
            and smf['sessionAmbrKbps'] == smf['upfAmbrKbps']
            and all(smf[k] is False for k in ('n1Required', 'n2Required', 'n4Accepted')))


def _confirmed(smf):
    """N1/N2 count only when the SMF needed them (TS 23.502 §4.3.3.2); N4 and the UPF readback always."""
    if smf['state'] == 'rolled_back':  # Flags describe the undone update; callers compare the readback.
        return smf['upfVerified'] is True
    return (smf['state'] not in ('pending', 'failed') and smf['upfVerified'] is True
            and all(smf[n + 'Confirmed'] is True for n in ('n1', 'n2') if smf[n + 'Required'])
            and (smf['revision'] == 0 or smf['n4Accepted'] is True))


async def _settle(ops, checkpoint, check, after=None):
    """Bounded polling of idempotent reads. `after`: revision that a write must move past."""
    loop = asyncio.get_running_loop()
    deadline, smf, native = loop.time() + _SETTLE_SECONDS, None, None
    while True:
        try:
            native = await _native(ops, checkpoint['identity'])
            smf = await _smf(ops, checkpoint['epoch'])
            fresh = after is None or smf['revision'] > after
            if fresh and after is not None and smf['state'] in ('failed', 'rolled_back'):
                checkpoint['smfReason'] = smf.get('reason')  # Private: may name internal objects.
                raise PccError('SMF did not apply the policy update', _report(
                    'failed', 'SMF did not apply the policy update', smf, native))
            if fresh and check(smf, native):
                return smf, native
        except PccError:
            raise
        except Exception:
            pass  # A read is safe to repeat until the deadline.
        if loop.time() > deadline:
            reason = 'Policy was not verified on SMF, UE and UPF in time'
            raise PccError(reason, _report('failed', reason, smf, native))
        await asyncio.sleep(_POLL_SECONDS)


async def _pcf(method, path, **options):
    origin = os.environ.get('CITYVERSE_PCF_ORIGIN')  # Set by commissioning only for the dynamic-PCC PCF.
    if not origin:
        raise PccError('Dynamic PCC is not commissioned')
    try:
        async with httpx.AsyncClient(http1=False, http2=True, trust_env=False, follow_redirects=False,
                                     timeout=_HTTP_SECONDS) as client:
            from backend.onprem.core import agent_gateway
            # TS 29.514 §4.2.2–4.2.4. Keep policy writes distinct from evidence reads.
            with agent_gateway.call('action' if method != 'GET' else 'tool', 'pcf.policy-authorization'):
                with agent_gateway.attempt('http', 'pcf.policy-authorization') as attempt:
                    headers = dict(options.pop('headers', {}), **attempt.headers)
                    return await client.request(method, origin + _BASE + path, headers=headers, **options)
    except httpx.HTTPError as error:  # Never resend; never report the URL or body.
        raise PccError(f'PCF request failed ({type(error).__name__})') from None


def _request(ops, qos, notif_uri):
    """Return (N5 POST body, 5QI) built only from trusted server-side state."""
    profile = qos.get('profile')
    if profile not in PROFILE_5QI:
        raise PccError('Unknown QoS profile')
    five_qi, row = PROFILE_5QI[profile], ops.row
    rates = [qos.get('maxKbps'), qos.get('gbrKbps') or {}]
    if not all(isinstance(r, dict) and all(type(v) is int and v > 0 for v in r.values()) for r in rates):
        raise PccError('Rates must be positive whole kbit/s')
    # Local policy (matches the PCF): the session limit and GBR need both directions.
    if (profile == 'session' or GBR_FIVE_QI[five_qi]) and row.get('direction') != 'bidirectional':
        raise PccError('This QoS profile needs bidirectional traffic')
    city = ops.commission.city
    service = next(s for s in city.profile(city.definition.service_catalog_ref, 'services').services
                   if s.id == ops.demand.service_id)
    bps = [{k: v * 1000 for k, v in r.items()} for r in rates]
    try:
        body = app_session_context(
            row, service, notif_uri, five_qi=five_qi, max_bps=bps[0], gfbr_bps=bps[1] or None,
            gbr_authorized=qos.get('allowGbr') is True, session_ambr=profile == 'session',
            supi=_target(ops.context, row)['identity']['supi'])
    except ValueError:
        # The converter may name a private flow endpoint. Only a stable reason reaches history.
        raise PccError('invalid_af_request') from None
    return body, five_qi


def _ue_matches(ue, smf):
    """Local cross-check of UE and UPF QoS flows and Session-AMBR (TS 23.501 §5.7.1, §5.7.2.6)."""
    ambr = ue.get('sessionAmbr') or {}
    default = ue.get('defaultQfi')
    rules = ue.get('rules') or ()
    qfis = {q['qfi'] for q in smf['nativeQers'] if q.get('qfi')}
    return (default in qfis and any(r.get('default') and r['qfi'] == default for r in rules)
            and all(r['qfi'] in qfis for r in rules)
            and {f['qfi'] for f in ue.get('flows') or ()} == qfis
            and dict(ul=ambr.get('uplinkKbps'), dl=ambr.get('downlinkKbps'))
            == smf['sessionAmbrKbps'] == smf['upfAmbrKbps'])


def _applied(ops, checkpoint, qos, five_qi, rejected, smf, native):
    """Does the readback equal exactly what was asked, on SMF/UPF and on the UE?"""
    ue = native.get('qos') or {}
    if smf['state'] not in ('applied', 'rolled_back') or not _confirmed(smf) or ue.get('rejected', 0) != rejected:
        return False
    if not _ue_matches(ue, smf):
        return False
    maximum = qos['maxKbps']
    if qos['profile'] == 'session':
        return smf['rules'] == [] and smf['sessionAmbrKbps'] == maximum
    row, rules = ops.row, {r['id']: r for r in smf['rules']}
    if (len(rules) != len(smf['rules']) or set(rules) != {'cv-' + d for d in maximum}
            or smf['sessionAmbrKbps'] != checkpoint['baseline']['sessionAmbrKbps']):
        return False
    # TS 23.501 §5.7.2.2 and TS 23.503 §6.1.3.2.4: ARP participates in QoS Flow binding.
    # Local PCF policy uses one ARP level (12, or 13 on default-flow collision) and the
    # SMF admits these application rules only on dedicated flows. Neither value is a scheduler weight.
    priorities = [r.get('arp') for r in rules.values()]
    if not priorities or any(type(p) is not int or p not in (12, 13) or p != priorities[0] for p in priorities):
        return False
    if any(type(r.get('qfi')) is not int or not 1 <= r['qfi'] <= 63 or r['qfi'] == ue['defaultQfi']
           for r in rules.values()):
        return False
    # Local PCF policy: a QER needs both MBRs, so a one-way rule repeats its rate.
    both = dict(ul=maximum.get('ul', maximum.get('dl')), dl=maximum.get('dl', maximum.get('ul')))
    gbr = qos.get('gbrKbps') or dict(ul=0, dl=0)
    server = str(ipaddress.IPv4Address(row['address']))
    for direction in maximum:
        rule = rules['cv-' + direction]
        port = row['dlPort'] if direction == 'dl' and row['direction'] == 'bidirectional' else row['port']
        # TS 29.512 §5.6.2.14: the PCC flow description is downlink oriented for both directions.
        wanted = dict(precedence=30 if direction == 'ul' else 31, fiveQi=five_qi, maxKbps=both, gbrKbps=gbr,
                      direction='UPLINK' if direction == 'ul' else 'DOWNLINK',
                      flowDescription=f"permit out 17 from {server} {port} to {row['ueIp']}")
        if any(rule.get(k) != v for k, v in wanted.items()):
            return False
        flow = next((f for f in ue.get('flows') or () if f['qfi'] == rule['qfi']), None)
        if not flow or flow.get('fiveQi') != five_qi:
            return False
        # Uplink classification needs a QoS rule in the UE (TS 23.501 §5.7.1.4, §5.7.1.5).
        if direction == 'ul' and not any(r['qfi'] == rule['qfi'] for r in ue.get('rules') or ()):
            return False
        # GFBR/MFBR of a GBR QoS flow (TS 23.501 §5.7.2.5).
        if GBR_FIVE_QI[five_qi] and any(
                flow.get(f'{kind}{name}Kbps', 0) != rates[leg] for kind, rates in (('gfbr', gbr), ('mfbr', both))
                for leg, name in (('ul', 'Uplink'), ('dl', 'Downlink'))):
            return False
    return True


async def capture(ops):
    """Read the pre-policy state of the demand's PDU session; return the private checkpoint."""
    row = ops.row
    identity = dict(demandId=row['demandId'], sessionId=row['pduSessionId'], ueIp=row['ueIp'],
                    generation=row['sessionKey']['generation'],
                    supi=_target(ops.context, row)['identity']['supi'])
    try:
        await _native(ops, identity)
        smf = await _smf(ops)
        usable = (_confirmed(smf) or _unchanged(smf)) and smf['rules'] == [] and smf['sessionAmbrKbps']
    except PccError:
        raise
    except Exception as error:
        raise PccError(f'Policy baseline could not be read ({type(error).__name__})') from None
    if not usable:
        raise PccError('Session has no clean, verified policy baseline')
    return dict(identity=identity, epoch=smf['establishedEpoch'], posted=False, appSessionId=None, qos=None,
                baseline=dict(sessionAmbrKbps=smf['sessionAmbrKbps'], nativeQers=_qers(smf)))


def _pruned(value):
    """Drop empty members, which the PCF's Go `json:",omitempty"` encoding may omit (local tolerance)."""
    if isinstance(value, dict):
        return {k: p for k, v in value.items() if (p := _pruned(v)) not in (None, '', 0, {}, [])}
    return [_pruned(v) for v in value] if isinstance(value, list) else value


async def _pcf_matches(session, request):
    """Does GET of this one resource show exactly `request` (notifUri, AF app, UE, SUPI, DNN, slice, media)?

    TS 29.514 §5.3.3.3.1 (GET Individual Application Session Context), on the commissioning origin only.
    The bounded polling is local policy: a PCF still waiting for the SMF does not show the result yet.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + _SETTLE_SECONDS
    while True:
        try:
            response = await _pcf('GET', '/' + session)
            if response.status_code == 200 and _pruned(response.json()['ascReqData']) == _pruned(request):
                return True
        except Exception:
            pass  # A read is safe to repeat until the deadline.
        if loop.time() > deadline:
            return False
        await asyncio.sleep(_POLL_SECONDS)


async def _adopt(checkpoint, save):
    """Take the expected id of a POST only after PCF GET proves that it is this round's resource.

    Local policy: otherwise (also on 404) the outcome stays unknown; nothing is resent or deleted.
    """
    expected = checkpoint.get('expectedSessionId')
    if not expected or not await _pcf_matches(expected, checkpoint['request']):
        raise PccError('Application session creation is unconfirmed; PCF state is unknown')
    checkpoint['appSessionId'] = expected
    await save(checkpoint)
    return expected


def _ue_state(native):
    """UE QoS rules, flows (5QI, GFBR/MFBR) and Session-AMBR, without counters (local; TS 23.501 §5.7.1)."""
    ue = native.get('qos') or {}
    return {k: ue.get(k) for k in ('defaultQfi', 'rules', 'flows', 'sessionAmbr')}


async def _restore_checkpoint(ops, checkpoint, session, previous, prior, ue_prior, after, save):
    # TS 29.512 §4.2.4.15: confirm the retained policy before undoing a local checkpoint.
    try:
        native = await _native(ops, checkpoint['identity'])
        smf = await _smf(ops, checkpoint['epoch'])
        ue = native.get('qos')  # Local: the UE agent reports from establishment, so none means no proof.
        # PCF and SMF state alone is no proof: UPF and UE must be back to the pre-write policy.
        if (smf['state'] != 'rolled_back' or smf['revision'] <= after or smf['upfVerified'] is not True
                or _state(smf) != prior or not ue or not _ue_matches(ue, smf) or _ue_state(native) != ue_prior):
            return False
        if not previous['request']:  # Failed POST: the resource stays, so the retry must PATCH it.
            previous = dict(qos=None, request=checkpoint['request'])
        if not await _pcf_matches(session, previous['request']):
            return False
        await save(dict(checkpoint, **previous))
    except Exception:
        return False
    checkpoint.update(previous)
    return True


async def apply(ops, checkpoint, qos, notif_uri, save):
    """Create (first call) or modify the AF session, then verify. Return the UI-safe report.

    qos: {profile, maxKbps: {ul?, dl?}, gbrKbps?: {ul, dl}, allowGbr} with exactly the active directions.
    notif_uri: the AF callback the PCF may notify.
    """
    body, five_qi = _request(ops, qos, notif_uri)
    session, confirmed = checkpoint['appSessionId'], False
    previous = prior = ue_prior = after = None
    try:
        if checkpoint.get('terminated'):  # TS 29.514 §4.2.5.3: a terminated context is only deleted.
            raise PccError('PDU session was terminated; revoke before applying')
        if checkpoint['posted'] and not session:  # An unknown create is recovered, never repeated.
            session, confirmed = await _adopt(checkpoint, save), True
        if session and qos['profile'] != checkpoint['profile']:
            raise PccError('Revoke the current profile before applying another')
        # Local policy: never modify (TS 29.514 §4.2.3.2) over a validated policy that has since drifted.
        # No qos means a failed create whose retained resource was never validated; its retry skips this.
        validated = session and qos != checkpoint.get('qos') and checkpoint.get('qos')
        drifted = 'Previous policy is no longer verified; nothing is modified'
        if validated and not await _pcf_matches(session, checkpoint['request']):
            raise PccError(drifted)
        native = await _native(ops, checkpoint['identity'])
        before = await _smf(ops, checkpoint['epoch'])
        rejected = (native.get('qos') or {}).get('rejected', 0)
        if not session or qos != checkpoint['qos']:  # An identical request is only re-verified.
            if before['state'] in ('pending', 'failed'):
                raise PccError('Session has a pending or failed policy update')
            if validated and not _applied(ops, checkpoint, validated, five_qi, rejected, before, native):
                raise PccError(drifted)
            after, prior, ue_prior = before['revision'], _state(before), _ue_state(native)
            previous = dict(qos=checkpoint.get('qos'), request=checkpoint.get('request'))
            if not session:
                baseline = checkpoint['baseline']
                if prior != ([], baseline['nativeQers'], baseline['sessionAmbrKbps']):
                    raise PccError('Session no longer matches its baseline')
                # Local CityVerse PCF convention (not 3GPP): the resource id derives from this round's
                # random notifUri. It is only an expectation until GET confirms it.
                checkpoint.update(posted=True, profile=qos['profile'], qos=qos, request=body['ascReqData'],
                                  expectedSessionId='cv-' + str(uuid.uuid5(uuid.NAMESPACE_URL, notif_uri)))
                write = dict(method='POST', path='', json=body)  # TS 29.514 §4.2.2.
            else:
                # TS 29.514 §4.2.3.2: modification by JSON merge patch.
                media = dict(medComponents=body['ascReqData']['medComponents'])
                checkpoint.update(qos=qos, request=dict(previous['request'] or body['ascReqData'], **media))
                write = dict(method='PATCH', path='/' + session, content=json.dumps(dict(ascReqData=media)),
                             headers={'content-type': 'application/merge-patch+json'})
                confirmed = False
            await save(checkpoint)  # Before the write, so that apply and revoke can recover it.
            try:
                response = await _pcf(**write)
            except PccError:
                response = None  # No answer: the write may have succeeded. Only GET decides.
            if response is not None and 400 <= response.status_code < 500:  # Rejected: nothing changed.
                checkpoint.update(previous, posted=bool(session))
                after = None
                await save(checkpoint)
                raise PccError(f"PCF refused the application session {write['method']} (HTTP {response.status_code})")
            if not session:  # Also for 201: the server-supplied Location is never followed.
                session, confirmed = await _adopt(checkpoint, save), True
        if not confirmed:
            if not await _pcf_matches(session, checkpoint.get('request') or body['ascReqData']):
                raise PccError('PCF readback does not confirm the application session')
            confirmed = True
        smf, native = await _settle(
            ops, checkpoint, lambda s, n: _applied(ops, checkpoint, qos, five_qi, rejected, s, n), after)
    except PccError as error:
        if session and after is not None and await _restore_checkpoint(
                ops, checkpoint, session, previous, prior, ue_prior, after, save):
            confirmed = False
        error.report['pcfConfirmed'] = confirmed
        raise
    except Exception as error:
        failure = PccError(f'Policy update failed ({type(error).__name__})')
        failure.report['pcfConfirmed'] = confirmed
        raise failure from None
    # PCF acceptance alone is not completion: N1/N2/N4 come from the SMF readback above.
    return dict(_report('applied', None, smf, native), pcfConfirmed=True)


async def revoke(ops, checkpoint, save):
    """Delete the AF session and prove that the baseline is back. Safe to call again after a failure."""
    confirmed = False  # Here: PCF GET showed that the resource is gone.
    try:
        terminated = checkpoint.get('terminated')
        if not terminated:
            native = await _native(ops, checkpoint['identity'])
            await _smf(ops, checkpoint['epoch'])
            rejected = (native.get('qos') or {}).get('rejected', 0)
        session = checkpoint['appSessionId']
        if checkpoint['posted'] and not session:
            session = await _adopt(checkpoint, save)  # Raises rather than delete an unproven resource.
        if session:
            # TS 29.514 §4.2.4. After 404 (already terminated) restoration still has to be proven.
            response = await _pcf('POST', f'/{session}/delete')
            if response.status_code not in (204, 404):
                raise PccError(f'PCF refused the deletion (HTTP {response.status_code})')
            response = await _pcf('GET', '/' + session)  # TS 29.514 §5.3.3.3.1.
            if response.status_code != 404:
                raise PccError(f'PCF deletion is not confirmed (HTTP {response.status_code})')
            confirmed = True
        if terminated:
            # TS 29.514 §4.2.5.3: the AF deletes the application context after
            # notification. There is no PDU session left to restore or inspect.
            return dict(_report('terminated', 'PDU session was terminated; its resources no longer exist'),
                        verified=False, pcfConfirmed=confirmed)
        baseline = checkpoint['baseline']
        # Recover an earlier no-op request only after proving PCF deletion and exact
        # baseline QERs. An untouched UE may not yet have a modification report.
        same_limit = (confirmed and checkpoint.get('profile') == 'session'
                      and (checkpoint.get('qos') or {}).get('maxKbps') == baseline['sessionAmbrKbps'])

        def restored(smf, native):
            ue = native.get('qos') or {}
            if (smf['rules'] != [] or _qers(smf) != baseline['nativeQers']
                    or smf['sessionAmbrKbps'] != baseline['sessionAmbrKbps'] or ue.get('rejected', 0) != rejected):
                return False
            if same_limit and _unchanged(smf):
                return not ue or _ue_matches(ue, smf)
            return _confirmed(smf) and _ue_matches(ue, smf)

        smf, native = await _settle(ops, checkpoint, restored)
        if same_limit and _unchanged(smf):
            return dict(_report('unchanged', 'session_ambr_unchanged', smf, native), verified=False,
                        pcfConfirmed=True)
    except PccError as error:
        error.report['pcfConfirmed'] = confirmed
        raise
    except Exception as error:
        failure = PccError(f'Policy removal failed ({type(error).__name__})')
        failure.report['pcfConfirmed'] = confirmed
        raise failure from None
    # The caller persists the report before clearing the checkpoint. A retry can still prove deletion.
    return dict(_report('revoked', None, smf, native), pcfConfirmed=confirmed)
