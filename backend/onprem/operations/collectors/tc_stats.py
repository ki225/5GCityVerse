#!/usr/bin/env python3
"""Read-only tc statistics exporter for gNB and UPF Pods (standard library only).

Reads qdisc and class statistics with an unprivileged NETLINK_ROUTE dump (RTM_GETQDISC, RTM_GETTCLASS), so the sidecar
needs no tc binary, no NET_ADMIN and no root. Pods share one network namespace, so the dump sees the interfaces that
`latency_rules.py` manages. Prometheus scrapes /metrics (annotations on the Pod); every scrape dumps once.

    python tc_stats.py --role gnb|upf --id <gnb-id|upf-id> --host $(POD_IP) --port 9084
    python tc_stats.py --dump-raw      # JSON with the raw netlink messages (fixture capture), no server

Single file on purpose: it is mounted from one ConfigMap key and imports nothing from this repository.
"""
from __future__ import annotations

import argparse
import json
import socket
import struct
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# Same table as latency_rules.MANAGED (tests assert equality). Only these interfaces are exported.
MANAGED = {'gnb': ('eth0', 'n3'), 'upf': ('n3', 'n6')}
# Direction of the traffic the egress qdisc of (role, interface) shapes (latency_rules.py module docstring).
DIRECTION = {('gnb', 'n3'): 'uplink', ('gnb', 'eth0'): 'downlink', ('upf', 'n3'): 'downlink', ('upf', 'n6'): 'uplink'}

RTM_GETQDISC, RTM_GETTCLASS = 38, 42
NLM_F_REQUEST, NLM_F_ROOT, NLM_F_MATCH = 0x1, 0x100, 0x200
NLMSG_ERROR, NLMSG_DONE = 2, 3
TC_H_ROOT = 0xFFFFFFFF
TCA_KIND, TCA_OPTIONS, TCA_STATS, TCA_STATS2 = 1, 2, 3, 7
TCA_STATS_BASIC, TCA_STATS_QUEUE = 1, 3
TCA_HTB_PARMS, TCA_HTB_RATE64, TCA_HTB_CEIL64 = 1, 6, 7
NLA_TYPE_MASK = 0x3FFF
# One scrape reads every managed interface within this budget (Prometheus scrape_timeout is 4 s).
SCRAPE_BUDGET_S = 3.0
HTTP_TIMEOUT_S = 5.0

# struct gnet_stats_basic: u64 bytes, u32 packets (12 bytes; later kernels pad it, only the prefix is read)
# struct gnet_stats_queue: u32 qlen, backlog, drops, requeues, overlimits (20 bytes)
# struct tc_htb_opt: tc_ratespec rate (cell_log u8, linklayer u8, overhead u16, cell_align s16, mpu u16, rate u32),
#   tc_ratespec ceil, u32 buffer, cbuffer, quantum, level, prio (44 bytes). rate = byte 8, ceil = byte 20.
HTB_RATE_OFFSET, HTB_CEIL_OFFSET, HTB_PARMS_SIZE = 8, 20, 44


def fmt_handle(value: int) -> str:
    if value == TC_H_ROOT:
        return 'root'
    return '%x:%x' % (value >> 16, value & 0xFFFF)


def attributes(data: bytes, start: int, end: int):
    offset = start
    while offset + 4 <= end:
        length, kind = struct.unpack_from('=HH', data, offset)
        if length < 4 or offset + length > end:
            return
        yield kind & NLA_TYPE_MASK, data[offset + 4:offset + length]
        offset += (length + 3) & ~3


def dump(message_type: int, ifindex: int = 0, deadline: float | None = None) -> list[bytes]:
    """All messages of one RTM_GET* dump, raw (header included). The kernel dumps classes per interface only."""
    sock = socket.socket(socket.AF_NETLINK, socket.SOCK_RAW, 0)
    try:
        sock.bind((0, 0))
        body = struct.pack('=BxxxiIII', 0, ifindex, 0, 0, 0)   # tcmsg: family, ifindex (0 = all, qdiscs only)
        sock.send(struct.pack('=IHHII', 16 + len(body), message_type, NLM_F_REQUEST | NLM_F_ROOT | NLM_F_MATCH, 1, 0) + body)
        out: list[bytes] = []
        while True:
            remaining = 3.0 if deadline is None else deadline - time.monotonic()
            if remaining <= 0:
                raise OSError('netlink dump exceeded the scrape budget')
            sock.settimeout(remaining)
            try:
                data = sock.recv(1 << 20)
            except socket.timeout:
                raise OSError('netlink dump timed out') from None
            offset = 0
            while offset < len(data):
                length, kind = struct.unpack_from('=IH', data, offset)
                if length < 16:
                    raise OSError('truncated netlink message')
                if kind == NLMSG_DONE:
                    return out
                if kind == NLMSG_ERROR:
                    raise OSError('netlink error %d' % -struct.unpack_from('=i', data, offset + 16)[0])
                out.append(data[offset:offset + length])
                offset += (length + 3) & ~3
    finally:
        sock.close()


def dump_classes(ifnames: dict[int, str], deadline: float | None = None, failures: list | None = None) -> list[bytes]:
    """Class dumps per interface. With `failures` a failing interface is recorded and skipped (partial result)."""
    out: list[bytes] = []
    for ifindex in ifnames:
        try:
            out += dump(RTM_GETTCLASS, ifindex, deadline)
        except OSError as exc:
            if failures is None:
                raise
            failures.append((ifnames[ifindex], str(exc)))
    return out


def parse(message: bytes, ifnames: dict[int, str], is_class: bool) -> dict | None:
    """One tcmsg to a flat record, or None for an unknown interface."""
    _, ifindex, handle, parent, _info = struct.unpack_from('=BxxxiIII', message, 16)
    record = {'interface': ifnames.get(ifindex), 'ifindex': ifindex, 'object': 'class' if is_class else 'qdisc',
              'kind': '', 'handle': handle, 'parent': parent, 'bytes': 0, 'packets': 0, 'drops': 0, 'requeues': 0,
              'overlimits': 0, 'backlog_bytes': 0, 'backlog_packets': 0, 'rate_bytes': None, 'ceil_bytes': None}
    rate64 = ceil64 = None
    for kind, value in attributes(message, 36, len(message)):
        if kind == TCA_KIND:
            record['kind'] = value.split(b'\0', 1)[0].decode('ascii', 'replace')
        elif kind == TCA_STATS2:
            for sub, payload in attributes(value, 0, len(value)):
                if sub == TCA_STATS_BASIC and len(payload) >= 12:
                    record['bytes'], record['packets'] = struct.unpack_from('=QI', payload)
                elif sub == TCA_STATS_QUEUE and len(payload) >= 20:
                    qlen, backlog, drops, requeues, overlimits = struct.unpack_from('=5I', payload)
                    record.update(backlog_packets=qlen, backlog_bytes=backlog, drops=drops, requeues=requeues, overlimits=overlimits)
        elif kind == TCA_OPTIONS and record['kind'] == 'htb':
            for sub, payload in attributes(value, 0, len(value)):
                if sub == TCA_HTB_PARMS and len(payload) >= HTB_PARMS_SIZE:
                    record['rate_bytes'] = struct.unpack_from('=I', payload, HTB_RATE_OFFSET)[0]
                    record['ceil_bytes'] = struct.unpack_from('=I', payload, HTB_CEIL_OFFSET)[0]
                elif sub == TCA_HTB_RATE64 and len(payload) >= 8:
                    rate64 = struct.unpack_from('=Q', payload)[0]
                elif sub == TCA_HTB_CEIL64 and len(payload) >= 8:
                    ceil64 = struct.unpack_from('=Q', payload)[0]
    if rate64 is not None:
        record['rate_bytes'] = rate64
    if ceil64 is not None:
        record['ceil_bytes'] = ceil64
    return record if record['interface'] else None


def read_records(raw: dict | None = None, failures: list | None = None) -> list[dict]:
    """Records of qdiscs and classes; `raw` replays a captured dump (tests), None reads the live namespace.
    The qdisc dump failing raises; class dumps failing per interface are appended to `failures` when it is given."""
    if raw is None:
        managed = {i for names in MANAGED.values() for i in names}
        ifnames = dict(socket.if_nameindex())
        deadline = time.monotonic() + SCRAPE_BUDGET_S
        qdiscs = dump(RTM_GETQDISC, 0, deadline)
        classes = dump_classes({i: n for i, n in ifnames.items() if n in managed}, deadline, failures)
    else:
        ifnames = {int(k): v for k, v in raw['ifnames'].items()}
        qdiscs = [bytes.fromhex(item) for item in raw['qdisc']]
        classes = [bytes.fromhex(item) for item in raw['class']]
    records = [parse(m, ifnames, False) for m in qdiscs] + [parse(m, ifnames, True) for m in classes]
    return [r for r in records if r]


def series(records: list[dict], role: str) -> list[dict]:
    """Exported rows: every HTB class, plus the root qdisc of an interface that has no HTB (classid `root`)."""
    managed = MANAGED[role]
    htb_interfaces = {r['interface'] for r in records if r['object'] == 'class' and r['kind'] == 'htb'}
    rows = []
    for r in records:
        if r['interface'] not in managed:
            continue
        if r['object'] == 'class' and r['kind'] == 'htb':
            classid, parent = fmt_handle(r['handle']), fmt_handle(r['parent'])
        elif r['object'] == 'qdisc' and r['parent'] == TC_H_ROOT and r['interface'] not in htb_interfaces:
            classid, parent = 'root', 'root'
        else:
            continue
        rows.append(dict(r, classid=classid, parent_id=parent, direction=DIRECTION[(role, r['interface'])]))
    return sorted(rows, key=lambda x: (x['interface'], x['classid']))


COUNTERS = (
    ('sent_bytes_total', 'bytes', 'Bytes sent by the class or root qdisc'),
    ('sent_packets_total', 'packets', 'Packets sent by the class or root qdisc'),
    ('dropped_packets_total', 'drops', 'Packets dropped (tail drop of the netem below, plus netem random loss)'),
    ('overlimits_total', 'overlimits', 'Times the class was throttled above its rate'),
    ('requeues_total', 'requeues', 'Requeues'),
)
GAUGES = (('backlog_bytes', 'backlog_bytes', 'Queued bytes, including packets inside the netem delay line'),
          ('backlog_packets', 'backlog_packets', 'Queued packets, including packets inside the netem delay line'))


def escape(value: str) -> str:
    return value.replace('\\', '\\\\').replace('"', '\\"').replace('\n', '\\n')


def render(rows: list[dict], role: str, ident: str, now: float, read_errors: int) -> str:
    """Prometheus text. No `pod` label on purpose: the scrape job adds it and would rename ours to exported_pod."""
    def labels(row):
        return '{%s}' % ','.join('%s="%s"' % (k, escape(v)) for k, v in (
            ('role', role), ('id', ident), ('interface', row['interface']), ('direction', row['direction']),
            ('classid', row['classid']), ('parent', row['parent_id']), ('peer', '')))
    out = []
    for name, field, help_text in COUNTERS:
        out += ['# HELP cityverse_tc_%s %s' % (name, help_text), '# TYPE cityverse_tc_%s counter' % name]
        out += ['cityverse_tc_%s%s %d' % (name, labels(r), r[field]) for r in rows]
    for name, field, help_text in GAUGES:
        out += ['# HELP cityverse_tc_%s %s' % (name, help_text), '# TYPE cityverse_tc_%s gauge' % name]
        out += ['cityverse_tc_%s%s %d' % (name, labels(r), r[field]) for r in rows]
    for name, field, help_text in (('class_rate_bps', 'rate_bytes', 'HTB class rate (guaranteed)'),
                                   ('class_ceil_bps', 'ceil_bytes', 'HTB class ceil (effective capacity)')):
        out += ['# HELP cityverse_tc_%s %s' % (name, help_text), '# TYPE cityverse_tc_%s gauge' % name]
        out += ['cityverse_tc_%s%s %d' % (name, labels(r), r[field] * 8) for r in rows if r[field] is not None]
    out += ['# HELP cityverse_tc_last_read_timestamp_seconds Unix time of this dump', '# TYPE cityverse_tc_last_read_timestamp_seconds gauge']
    for interface in MANAGED[role]:
        if not any(r['interface'] == interface for r in rows):
            continue  # interface gone or unreadable: no timestamp, so the reader sees stale/unknown, not a fresh zero
        out.append('cityverse_tc_last_read_timestamp_seconds{role="%s",id="%s",interface="%s"} %.3f' % (role, escape(ident), interface, now))
    out += ['# HELP cityverse_tc_read_errors_total Failed netlink dumps', '# TYPE cityverse_tc_read_errors_total counter',
            'cityverse_tc_read_errors_total{role="%s",id="%s"} %d' % (role, escape(ident), read_errors)]
    return '\n'.join(out) + '\n'


def serve(role: str, ident: str, host: str, port: int) -> None:
    state = {'errors': 0}
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        timeout = HTTP_TIMEOUT_S  # a slow client cannot hold a thread

        def log_message(self, *args):
            pass

        def reply(self, status: int, body: str, content_type='text/plain; version=0.0.4; charset=utf-8'):
            data = body.encode()
            self.send_response(status)
            self.send_header('Content-Type', content_type)
            self.send_header('Content-Length', str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path == '/healthz':
                return self.reply(200, 'ok\n')
            if self.path.split('?')[0] != '/metrics':
                return self.reply(404, 'not found\n')
            failures: list = []
            try:
                rows = series(read_records(failures=failures), role)
            except (OSError, struct.error) as exc:
                with lock:
                    state['errors'] += 1
                    errors = state['errors']
                return self.reply(503, 'netlink read failed: %s\ncityverse_tc_read_errors_total %d\n' % (exc, errors))
            with lock:
                state['errors'] += len(failures)
                errors = state['errors']
            self.reply(200, render(rows, role, ident, time.time(), errors))

    ThreadingHTTPServer((host, port), Handler).serve_forever()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--role', choices=sorted(MANAGED))
    parser.add_argument('--id')
    parser.add_argument('--host', default='0.0.0.0')
    parser.add_argument('--port', type=int, default=9084)
    parser.add_argument('--dump-raw', action='store_true', help='print the raw netlink dump as JSON (fixture capture)')
    args = parser.parse_args(argv)
    if args.dump_raw:
        print(json.dumps({'time': time.time(), 'ifnames': {str(i): n for i, n in socket.if_nameindex()},
                          'qdisc': [m.hex() for m in dump(RTM_GETQDISC)], 'class': [m.hex() for m in dump_classes(dict(socket.if_nameindex()))]}))
        return 0
    if not args.role or not args.id:
        parser.error('--role and --id are required')
    serve(args.role, args.id, args.host, args.port)
    return 0


if __name__ == '__main__':
    sys.exit(main())
