from backend.onprem.core.time_codec import iso_datetime
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS
from collections import deque
from copy import deepcopy
import json
import math
import threading
import time
import re
import os
import logging
from backend.onprem.domain.intents.policy_errors import PolicyBlocked


SCHEMA = 'cityverse.continuous-iperf/v1'


MAX_LINE = 65536


def _stream_failure(error, role):
    """Record bounded code locations, never exception text or stream payloads."""
    try:
        causes, seen = [], set()
        while error is not None and id(error) not in seen and len(causes) < 4:
            seen.add(id(error))
            sites, trace = [], error.__traceback__
            while trace is not None:
                code = trace.tb_frame.f_code
                sites.append(dict(file=os.path.basename(code.co_filename)[:100],
                    function=code.co_name[:100], line=trace.tb_lineno))
                trace = trace.tb_next
            cause=dict(exceptionClass=type(error).__name__[:120], sites=sites[-3:])
            interval=getattr(error,'continuous_interval_diagnostic',None)
            if (type(interval) is dict and set(interval)=={'begin','end','previous','duration'}
                    and all(type(v) in (int,float) and math.isfinite(v) and 0<=v<=1e6 for v in interval.values())):
                cause['interval']=dict(interval)
            causes.append(cause)
            error = error.__cause__ or error.__context__
        logging.getLogger(__name__).warning('traffic.continuous_stream_failure %s',
            json.dumps(dict(role=role if role in {'client', 'server', 'application'} else 'unknown',
                causes=causes), sort_keys=True))
    except Exception:
        pass


GUARD_CHECKS=frozenset({'roundIdMatches','generationMatches','stagePermitsTraffic','fleetLeaseMatches',
    'populationRevisionMatches','sessionSetMatches','fenceIdentityMatches','nativeIdentityMatches','nativeGenerationMatches',
    'nativeSchemaVerified','nativeSessionPresent','nativeTrafficVerified'})


def _safe_guard_clock(value):
    """Project clock metadata only; malformed values cannot carry arbitrary text."""
    if type(value) is not dict:return None
    def number(raw,low=-1e10,high=1e12):
        return raw if type(raw) in (int,float) and low<=raw<=high and math.isfinite(raw) else None
    def stamp(raw):
        if type(raw) in (int,float):return number(raw,0)
        if type(raw) is str and len(raw)<=64 and re.fullmatch(r'[0-9TtZz+: .-]+',raw):
            try:
                if math.isfinite(float(raw)):return raw
            except ValueError:
                try:
                    if math.isfinite(iso_datetime(raw).timestamp()):return raw
                except (ValueError,OverflowError,OSError):pass
        return None
    from backend.onprem.runtime.traffic.capability import OWNERSHIP_REASONS
    return dict(cachedClockType=value.get('cachedClockType') if value.get('cachedClockType') in
        ('str','int','float','bool','NoneType','other') else 'other',cachedClockValue=stamp(value.get('cachedClockValue')),
        checkedAt=number(value.get('checkedAt'),0),cachedAge=number(value.get('cachedAge')),
        refreshAttempted=value.get('refreshAttempted') is True,
        refreshResult=value.get('refreshResult') if type(value.get('refreshResult')) is str and
            value['refreshResult'] in OWNERSHIP_REASONS|{'not_requested','ineligible'} else 'unknown',
        nativeClockValue=stamp(value.get('nativeClockValue')),nativeAge=number(value.get('nativeAge')),
        finalDecisionAt=number(value.get('finalDecisionAt'),0))


def continuous_guard_diagnostic(error):
    from backend.onprem.runtime.traffic.capability import native_ownership_diagnostic, OWNERSHIP_REASONS
    if native_ownership_diagnostic(error) is None:return None
    value=getattr(error,'continuous_guard_failure',None)
    if type(value) is not dict or set(value)!={'schemaVersion','phase','ordinal','capturedAt','guardReason','checks'}:return None
    if (value['schemaVersion']!='cityverse.continuous-guard-failure/v1' or value['phase']!='continuous_verify'
            or type(value['ordinal']) is not int or not 1<=value['ordinal']<=2**53
            or type(value['capturedAt']) not in (int,float) or not math.isfinite(value['capturedAt'])
            or not 0<=value['capturedAt']<=1e12 or type(value['guardReason']) is not str or value['guardReason'] not in OWNERSHIP_REASONS
            or type(value['checks']) is not dict or set(value['checks'])-GUARD_CHECKS
            or any(type(v) is not bool and v is not None for v in value['checks'].values())):return None
    return deepcopy(value)


def _number(value, *, positive=False):
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0 or (positive and value == 0):
        raise PolicyBlocked('Invalid native stream counter or source clock')
    return value


def retained_sender_start(claim, job, report):
    """Recover previously observed sender origin after its data ring rolls."""
    if not report:
        return None
    sender=report['senderInterval']
    receiver=report['receiverInterval']
    if (report.get('nativeJobId')!=claim['job_id'] or report.get('binding')!=job['binding']
            or report.get('serviceRoute')!=job['serviceRoute'] or report.get('direction')!=job['direction']
            or report.get('receiverPodUid')!=job['receiver_uid'] or report.get('nativeProcesses')!=claim['processes']
            or report.get('endpoint')!=job['endpoint'] or report.get('port')!=job['port']
            or sender.get('role')!='client' or sender.get('sender') is not True
            or receiver.get('role')!='server' or receiver.get('sender') is not False
            or not sender.get('cookie') or sender.get('cookie')!=receiver.get('cookie')
            or any(v.get('job_id')!=claim['job_id'] or v.get('source_clock_verified') is not True
                   or v.get('binding')!=job['binding'] or v.get('source')!='native-iperf3-json-stream'
                   for v in (sender,receiver))):
        raise PolicyBlocked('Retained native stream origin changed')
    return dict(cookie=sender['cookie'],epoch=sender['connection_epoch'],
                accounting_timestamp=deepcopy(sender['accounting_timestamp']))


class IntervalCollector:
    """Small, locked history of actual source intervals from both endpoints."""
    def __init__(self, identity, *, capacity=24):
        required = ('job_id', 'ue_pod_uid', 'server_pod_uid', 'session_key', 'direction', 'offered_bps')
        if (any(not identity.get(k) for k in required) or identity['direction'] not in ('ul', 'dl')
                or type(identity['offered_bps']) is not int or identity['offered_bps'] <= 0
                or type(capacity) is not int or not 6 <= capacity <= 120):
            raise PolicyBlocked('Invalid continuous flow identity')
        self.identity = deepcopy(identity)
        self.capacity = capacity
        self.starts, self.native_processes = {}, {}
        self.retained_interval_floor = {}
        self.clock_mappings = {}
        self.intervals = {'client': deque(maxlen=capacity), 'server': deque(maxlen=capacity)}
        self.last_end = {}
        self.lock = threading.RLock()
        self.failure = None
        self.pending_reads = set()

    def fail(self, reason):
        with self.lock:
            self.failure = reason

    def ingest(self, role, line):
        with self.lock:
            try:
                return self._ingest(role, line)
            except (ValueError, TypeError, KeyError, PolicyBlocked) as exc:
                self.failure = 'native_stream_invalid'
                raise PolicyBlocked('Invalid or discontinuous native stream') from exc

    def _ingest(self, role, line):
        if self.failure or role not in self.intervals or not isinstance(line, str) or len(line) > MAX_LINE:
            raise PolicyBlocked('Native stream unavailable')
        event = json.loads(line)
        kind, data = event['event'], event['data']
        if kind == 'start':
            if role in self.starts:
                raise PolicyBlocked('Native process restarted')
            cookie = data['cookie']
            stamp = _number(data['timestamp']['timesecs'], positive=True)
            test = data['test_start']
            if (not isinstance(cookie, str) or not cookie or len(cookie) > 128
                    or test['protocol'] != 'UDP' or test['reverse'] != int(self.identity['direction'] == 'dl')):
                raise PolicyBlocked('Native direction/protocol changed')
            if self.starts and cookie != next(iter(self.starts.values()))['cookie']:
                raise PolicyBlocked('Native client/server cookie mismatch')
            self.starts[role] = {'cookie': cookie, 'epoch': stamp,
                                 'accounting_timestamp': deepcopy(data.get('accounting_timestamp'))}
            return
        if kind != 'interval':
            if kind in ('end', 'error'):
                self.failure = 'native_job_ended' if kind == 'end' else 'native_job_failed'
            return
        start = self.starts[role]
        counter = data['sum']
        expected_sender = role == ('client' if self.identity['direction'] == 'ul' else 'server')
        if counter.get('sender') is not expected_sender or counter.get('omitted') is True:
            raise PolicyBlocked('Unexpected source endpoint or omitted interval')
        begin, end = _number(counter['start']), _number(counter['end'], positive=True)
        duration = _number(counter['seconds'], positive=True)
        if end <= begin or abs(end - begin - duration) > .001:
            raise PolicyBlocked('Invalid native source interval')
        previous = self.last_end.get(role)
        if previous is None:
            floor=self.retained_interval_floor.get(role)
            if (floor is None and abs(begin) > .001) or (floor is not None and begin+.001 < floor):
                raise PolicyBlocked('Initial native interval is missing or predates its retained receipt')
        if previous is not None and abs(begin - previous) > .001:
            error=PolicyBlocked('Missing, duplicate, or out-of-order native interval')
            error.continuous_interval_diagnostic=dict(begin=begin,end=end,previous=previous,duration=duration)
            raise error
        received = _number(counter['bytes'])
        if type(received) is not int:
            raise PolicyBlocked('Native byte counter is not integral')
        rate = _number(counter['bits_per_second'])
        if abs(rate - received * 8 / duration) > max(1, rate * .001):
            raise PolicyBlocked('Native byte/rate mismatch')
        row = {**self.identity, 'schema': SCHEMA, 'role': role, 'sender': expected_sender,
               'cookie': start['cookie'],
               'relative_start': begin, 'relative_end': end, 'source_start': start['epoch'] + begin,
               'source_end': start['epoch'] + end, 'seconds': duration, 'bytes': received,
               'bits_per_second': rate, 'source': 'native-iperf3-json-stream'}
        # The standard iperf timestamp is recorded on connection, BEFORE the
        # accounting origin. Preserve it as an estimate, never as verified time.
        row['connection_epoch'] = start['epoch']
        row['source_clock_verified'] = False
        row['accounting_timestamp'] = deepcopy(start['accounting_timestamp'])
        mapping, phase = self.clock_mappings.get(role), start['accounting_timestamp']
        if phase is not None:
            if (not isinstance(phase, dict) or set(phase) != {'schema', 'clock', 'before_usec', 'after_usec'}
                    or phase.get('schema') != 'cityverse.iperf-accounting/v2'
                    or phase.get('clock') != 'CLOCK_BOOTTIME'):
                raise PolicyBlocked('Unknown native accounting clock')
            before, after = _number(phase['before_usec']), _number(phase['after_usec'])
            if (before > after or after-before > 1_000_000 or after > 2**53
                    or int(before) != before or int(after) != after):
                raise PolicyBlocked('Inverted native accounting clock')
            row['boot_start_lower'] = before/1_000_000 + begin
            row['boot_start_upper'] = after/1_000_000 + begin
            row['boot_end_lower'] = before/1_000_000 + end
            row['boot_end_upper'] = after/1_000_000 + end
            if mapping is not None:
                values = [_number(mapping[k]) for k in ('wall_before', 'wall_after', 'boottime_before', 'boottime_after')]
                wall_before, wall_after, boot_before, boot_after = values
                resolution = _number(mapping.get('resolution_seconds', 0))
                if resolution > .1:
                    raise PolicyBlocked('Native clock mapping resolution is insufficient')
                if mapping.get('resolution_applied') is not True:
                    boot_after += resolution
                native_boot = self.native_processes.get(role, {}).get('boot_id')
                if native_boot is not None and mapping.get('boot_id') != native_boot:
                    raise PolicyBlocked('Native accounting clock boot identity changed')
                if wall_before > wall_after or boot_before > boot_after:
                    raise PolicyBlocked('Invalid native wall/boot clock bracket')
                lower, upper = wall_before-boot_after, wall_after-boot_before
                row.update(source_start_lower=row['boot_start_lower']+lower,
                           source_start_upper=row['boot_start_upper']+upper,
                           source_end_lower=row['boot_end_lower']+lower,
                           source_end_upper=row['boot_end_upper']+upper,
                           source_epoch_lower=before/1_000_000+lower,
                           source_epoch_upper=after/1_000_000+upper,
                           clock_mapping=deepcopy(mapping), source_clock_verified=True)
                # Point fields are explicitly conservative bounds, NOT invented
                # packet epochs. Full brackets accompany every receipt.
                row['source_start'] = row['source_start_upper']
                row['source_end'] = row['source_end_lower']
        for key in ('packets', 'lost_packets', 'jitter_ms'):
            if key in counter:
                row[key] = _number(counter[key])
                if key != 'jitter_ms' and type(row[key]) is not int:
                    raise PolicyBlocked('Native packet counter is not integral')
        if not expected_sender and ('packets' not in row or 'lost_packets' not in row
                                    or row['lost_packets'] > row['packets']):
            raise PolicyBlocked('Missing actual UDP receiver counters')
        self.intervals[role].append(row)
        self.last_end[role] = end
        return deepcopy(row)

    def read(self, *, not_before, count=6, now=None, max_age=EVIDENCE_MAX_AGE_SECONDS, minimum_coverage_seconds=30):
        """Return acquisition order, with separate sender clocks; never resample."""
        with self.lock:
            if self.failure or len(self.starts) != 2:
                raise PolicyBlocked('Continuous native evidence unavailable')
            now = time.time() if now is None else now
            receiver_role = 'server' if self.identity['direction'] == 'ul' else 'client'
            sender_role = 'client' if receiver_role == 'server' else 'server'
            streams = {role: [deepcopy(r) for r in self.intervals[role] if r['source_start'] >= not_before]
                       for role in (receiver_role, sender_role)}
            for role, history in self.intervals.items():
                if history and history[0]['relative_start'] > 0 and not_before < history[0]['source_start']:
                    raise PolicyBlocked('Requested native interval history expired')
            if any(len(rows) < count for rows in streams.values()):
                return None
            if any(not row['source_clock_verified'] for rows in streams.values() for row in rows):
                raise PolicyBlocked('Actual native accounting clock is not verified')
            # Preserve whole native intervals. Different endpoint clocks are not
            # rewritten into one artificial epoch and bytes are never prorated.
            begin = max(rows[0]['source_start'] for rows in streams.values())
            end = min(rows[-1]['source_end'] for rows in streams.values())
            if end - begin < minimum_coverage_seconds:
                return None
            if now - end > max_age or any(rows[-1]['source_end'] > now + 1 for rows in streams.values()):
                raise PolicyBlocked('Native interval clock stale or in future')
            return {'identity': deepcopy(self.identity), 'streams': {k: tuple(v) for k, v in streams.items()},
                    'receiver_role': receiver_role, 'sender_role': sender_role,
                    'common_coverage_start': begin, 'common_coverage_end': end,
                    'common_coverage_seconds': end - begin,
                    'native_processes': deepcopy(self.native_processes)}


def closed_interval_trace(closed, number=3):
    """Read whole intervals ending at the exact two previously selected raw bins."""
    streams=[]
    starts=[];ends=[]
    for handle,report,_ in closed.values():
        history=handle.collector
        roles={'server':'receiverInterval','client':'senderInterval'} if report['direction']=='ul' else {
            'client':'receiverInterval','server':'senderInterval'}
        with history.lock:
            if history.failure or history.pending_reads or history.native_processes!=report['nativeProcesses']:
                raise PolicyBlocked('Continuous interval process identity changed')
            rows={}
            for role,field in roles.items():
                originals=list(history.intervals[role])
                indices=[i for i,r in enumerate(originals) if r==report[field]]
                if len(indices)!=1:
                    raise PolicyBlocked('Original continuous interval no longer uniquely available')
                if indices[0]<number-1:
                    return None
                rows[role]=deepcopy(originals[indices[0]-number+1:indices[0]+1])
                starts.append(rows[role][0]['source_start']);ends.append(rows[role][-1]['source_end'])
            streams.append(dict(identity=deepcopy(history.identity),streams=rows,
                native_processes=deepcopy(history.native_processes),receiver_role=report['receiverInterval']['role'],
                sender_role=report['senderInterval']['role']))
    return dict(streams=streams,common_coverage_start=max(starts),common_coverage_end=min(ends),
        common_coverage_seconds=min(ends)-max(starts))
