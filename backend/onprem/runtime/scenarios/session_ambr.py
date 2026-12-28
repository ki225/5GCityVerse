"""Opt-in UPF QER cap of one non-GBR PDU session, written to the SMF's PFCP QER actuator.

Spec: 3GPP TS 28.312 §4.2.2/4.2.3 (intent), TS 23.501 §5.7.2.6 Aggregate Bit Rates (Session-AMBR limits
the Non-GBR QoS Flows of one PDU session, not one flow), TS 29.244 §7.5.4.5 (Update QER).
Local experimental control, not standard Session-AMBR provisioning: only the UPF QER changes. No PCF
decision is made and neither the UE nor the gNB is signalled. 'verified' is an SMF/QER readback, not
measured throughput or an authorised PCC rule. Restore-on-end and fail-closed rules are local policy.
"""
import asyncio
import ipaddress
import json
import logging
import os
import socket

from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator


def traceparent():
    """The current span's W3C traceparent as a mapping; empty without a span."""
    carrier = {}
    TraceContextTextMapPropagator().inject(carrier)
    carrier.pop('tracestate', None)
    return carrier


def _call(request):
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as client:
        client.settimeout(15)
        client.connect(os.environ['CITYVERSE_MANAGED_QOS_SOCKET'])
        client.send(json.dumps({**request, **traceparent()}).encode())
        raw = client.recv(65536)
    reply = json.loads(raw) if raw else None
    if not isinstance(reply, dict) or reply.get('error'):
        raise RuntimeError('SMF managed QoS: ' + str((reply or {}).get('error') or 'no response'))
    return reply


def _rates(value):
    rates = dict(uplink=value['ul'], downlink=value['dl'])
    # Bounds of the SMF actuator: a value outside them could never be written back.
    if not all(type(v) is int and 1 <= v <= 500000 for v in rates.values()):
        raise RuntimeError('Unsupported SMF Session-AMBR readback')
    return rates


def _wire(rates):
    return dict(ul=rates['uplink'], dl=rates['downlink'])


def _target(context, row):
    binding = next(b for b in context.bootstrap_commission.bindings if b.ue_id == row['ueId'])
    return dict(identity=dict(supi=binding.supi, sessionId=row['pduSessionId']), ueIp=row['ueIp'])


async def _read(target):
    reply = await asyncio.to_thread(_call, dict(target, phase='read'))
    return _rates(reply['beforeAmbrKbps']), reply['smContextRef']


async def _write(target, ref, rates, expected):
    # The actuator writes only the exact SM context that was read.
    identity = dict(target['identity'], smContextRef=ref)
    reply = await asyncio.to_thread(_call, dict(target, identity=identity, phase='direct',
                                                ratesKbps=_wire(rates), expectedAmbrKbps=_wire(expected)))
    readback = _rates(reply['afterAmbrKbps'])
    if reply['smContextRef'] != ref or readback != rates:
        raise RuntimeError('UPF QER readback differs from the requested session or rates')
    return readback


async def _report(execution, run):
    current = await asyncio.to_thread(execution.store.current, run)
    return ((current or {}).get('managementReport') or {}).get('sessionAmbr')


async def apply(execution, run, ops, row):
    """Cap the bound session before its traffic starts; any failure leaves it restored or blocked."""
    report = await _report(execution, run)
    if not report:
        return
    try:
        # A persisted 'before' without 'verified' is an interrupted write: never resume it.
        if report['status'] != 'verified' and (report['status'] != 'pending' or 'before' in report):
            raise RuntimeError('Session-AMBR cap cannot be resumed; end the round')
        native = await ops.control('status')
        target = _target(execution.context, row)
        if (native['supi'] != target['identity']['supi'] or native['sessionState'] != 'active'
                or native['nextPduSessionId'] != row['pduSessionId']
                or native['incarnation'] != row['sessionKey']['generation']
                or str(ipaddress.IPv4Address(native['ueIp'])) != row['ueIp']):
            raise RuntimeError('PDU session binding changed')
        if len(ops.smf['targets']) > 1 and (await ops._session_target(native)).get('upfId') != row['upfId']:
            raise RuntimeError('PDU session is not on its bound UPF')
        current, ref = await _read(target)
        requested = report['requested']
        if report['status'] == 'verified':
            if current != requested or ref != row.get('ambrSessionRef'):
                raise RuntimeError('Session-AMBR no longer matches the requested cap')
            return
        # Local policy: a cap never raises the rate the SMF currently enforces.
        if any(requested[k] > current[k] for k in requested):
            raise ValueError(f'Requested Session-AMBR exceeds the current {current}')
        # Persist the session and original rates before the write so it can be undone.
        await execution.save(run, row['demandId'], ambrSessionRef=ref)
        row['ambrSessionRef'] = ref
        report = dict(report, before=current)
        await execution.save(run, sessionAmbr=report)
        readback = await _write(target, ref, requested, current)
        await execution.save(run, sessionAmbr=dict(report, status='verified', readback=readback))
    except Exception:
        try:
            await restore(execution, run, row)
        except Exception as error:
            logging.getLogger(__name__).warning('Round %s Session-AMBR restore: %s', run, error)
        raise


async def restore(execution, run, row):
    """Write the original rates back and verify; raise while that is unproven (retryable)."""
    report = await _report(execution, run)
    if not report or report['status'] in ('restored', 'failed'):
        return
    if 'before' not in report:
        # 'before' is persisted ahead of every write, so nothing was changed.
        await execution.save(run, sessionAmbr=dict(report, status='failed'))
        return
    try:
        target = _target(execution.context, row)
        # managed_qos.go serves one connection at a time, so this read follows any
        # earlier write whose response was lost.
        current, ref = await _read(target)
        if ref != row['ambrSessionRef']:
            raise RuntimeError('PDU session changed before QER restoration')
        if current != report['before']:
            if current != report['requested']:
                raise RuntimeError('Session-AMBR was changed by another writer')
            current = await _write(target, ref, report['before'], current)
    except Exception:
        await execution.save(run, sessionAmbr=dict(report, status='blocked'))
        raise
    await execution.save(run, sessionAmbr=dict(report, status='restored', restored=current))
