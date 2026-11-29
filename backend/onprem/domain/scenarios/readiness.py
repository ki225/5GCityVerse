"""Establish the readiness and lease conditions for an intent attached to scenario traffic."""
from __future__ import annotations
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS, EXTENDED_MAX_AGE_SECONDS
from collections import Counter
import json
from backend.onprem.core.time_codec import timestamp
from backend.onprem.domain.evidence.sessions import IDENTITY_FIELDS, session_identity, session_rows
from backend.onprem.domain.evidence.measurements import fresh, validate_window
from backend.onprem.domain.evidence.ue import ran_connected
from backend.onprem.core.errors import RoundRuntimeBlocked



def _same_binding(expected, actual):
    """Observation clocks may advance; native PDU and serving identity may not."""
    keys = set(IDENTITY_FIELDS) | {'supi', 'scenario', 'slice', 'podUid', 'sessionId', 'upf',
        'generation', 'ueIp', 'ip', 'tun', 'smContextRef', 'pfcpSeid', 'dnn', 'sst', 'sd',
        'upfEpoch', 'demandGroupId', 'sourceLocation', 'servingCellId', 'servingGnb'}
    if any(actual.get(key) != expected[key] for key in keys if key in expected):
        return False
    for field in ('ranBinding', 'proof'):
        old, new = actual.get(field) or {}, expected.get(field) or {}
        if field == 'proof':
            old, new = old.get('spatialRan') or {}, new.get('spatialRan') or {}
        for key in ('gnbId', 'gnbPodUid', 'servingCellId', 'gnbSearchEndpoint'):
            if key in new and old.get(key) != new[key]:
                return False
    return True


def observation_job_scopes(snapshot):
    """Stable load/path/identity scope, excluding per-window tokens and clocks."""
    result = []
    for action in snapshot.get('actions', []):
        if action.get('kind') != 'traffic_window':
            continue
        for job in action.get('jobs', []):
            if 'binding' in job:
                identity = {key: job['binding'][key] for key in set(IDENTITY_FIELDS) | {'generation', 'supi',
                    'scenario', 'slice', 'sessionId', 'podUid', 'ueIp', 'ip', 'tun', 'upf', 'pfcpSeid',
                    'demandGroupId', 'servingCellId'} if key in job['binding']}
                scope = {key: job.get(key) for key in ('direction', 'receiver_uid', 'endpoint', 'port', 'duration', 'offered_mbps')}
                scope['binding'] = identity
            else:
                scope = {key: job.get(key) for key in ('generation', 'supi', 'ue_ip', 'ue_uid', 'session_id',
                    'tun', 'upf_name', 'sm_context_ref', 'pfcp_seid', 'upf_epoch', 'dnn', 'sst', 'sd',
                    'direction', 'receiver_uid', 'endpoint', 'port', 'duration', 'offered_kbps')}
            result.append(json.dumps(scope, sort_keys=True, separators=(',', ':')))
    return sorted(result)


def _completed_measurements(snapshot):
    """Read durable complete cohorts, never synthesize or renew their clocks."""
    retained = snapshot.get('latestCompletedObservation') or {}
    if (retained.get('schemaVersion') == 'cityverse.completed-observation/v1'
            and all(retained.get(key) == snapshot.get(key, 0 if key == 'populationRevision' else None)
                    for key in ('roundId', 'generation', 'populationRevision'))
            and retained.get('jobScopes') == observation_job_scopes(snapshot)):
        yield retained.get('measurements', []), retained.get('maximumAge', EVIDENCE_MAX_AGE_SECONDS)
    actions = snapshot.get('actions', [])
    by_id = {entry.get('id'): entry for entry in actions}
    for entry in reversed(actions):
        if entry.get('accepted') is not True:
            continue
        if entry.get('kind') == 'traffic_aggregate':
            windows = [by_id.get(identifier, {}) for identifier in entry.get('shardActionIds', [])]
            if not windows or any(window.get('accepted') is not True for window in windows):
                continue
        elif entry.get('kind') == 'traffic_window' and entry.get('shardCount', 1) == 1:
            windows = [entry]
        else:
            continue
        reports = [report for window in windows for report in window.get('reports', [])]
        if reports:
            rows = {}
            for report in reports:
                owner = report.get('binding') or {}
                identity = session_identity(owner)
                row = rows.setdefault(identity, dict(owner, roundId=snapshot.get('roundId'),
                    generation=snapshot.get('generation'), source='receiver', windows=[],
                    receivedUplinkMbps=None, receivedDownlinkMbps=None, rttMs=None))
                row['windows'].append(report)
                row['receivedUplinkMbps' if report.get('direction') == 'ul' else 'receivedDownlinkMbps'] = report.get('receivedMbps')
                row['observedAt'] = timestamp(min(w['finishedAt'] for w in row['windows']))
            yield list(rows.values()), EXTENDED_MAX_AGE_SECONDS if len(windows) > 1 else EVIDENCE_MAX_AGE_SECONDS


def completed_observation(snapshot, *, now=None):
    """Supply the last complete still-fresh cohort while its successor runs.

    Shared by policy observation and readiness. No source timestamp, epoch or
    identity is renewed. Effect evaluators must still enforce post-action time.
    """
    owners = {session_identity(row): row for row in session_rows(snapshot)}
    wanted = {(identity, direction) for identity in owners for direction in ('ul', 'dl')}
    def valid(rows, maximum_age):
        actual = []
        try:
            for row in rows:
                if row.get('roundId') != snapshot.get('roundId') or row.get('generation') != snapshot.get('generation'):
                    return False
                for report in row.get('windows', []):
                    identity = session_identity(report['binding'])
                    owner = owners.get(identity)
                    if owner is None or not _same_binding(dict(owner, generation=snapshot.get('generation')), report['binding']):
                        return False
                    job = dict(binding=report['binding'], direction=report['direction'],
                        receiver_uid=report['receiverPodUid'], endpoint=report['endpoint'], port=report['port'],
                        duration=report['durationSeconds'], offered_mbps=report['offeredTargetMbps'])
                    validate_window(job, report, now=now, maximum_age=maximum_age, allow_zero=True)
                    actual.append((identity, report['direction']))
            return bool(wanted and len(actual) == len(wanted) and set(actual) == wanted)
        except (KeyError, TypeError, ValueError, RoundRuntimeBlocked):
            return False
    current_age = EXTENDED_MAX_AGE_SECONDS if any(action.get('kind') == 'traffic_window' and action.get('shardCount', 1) > 1
                           for action in snapshot.get('actions', [])) else EVIDENCE_MAX_AGE_SECONDS
    if valid(snapshot.get('measurements', []), current_age):
        return snapshot
    for rows, maximum_age in _completed_measurements(snapshot):
        # The newest completed cohort is authoritative. Never fish backwards
        # for a superseded old success after a newer completed failure.
        if valid(rows, maximum_age):
            return dict(snapshot, measurements=rows,
                        observedAt=timestamp(min(w['finishedAt'] for r in rows for w in r['windows'])))
        break
    return snapshot


def _receipts(rows, jobs, owners, wanted, binding, now):
    receipts, limited = Counter(), False
    owners_by_id = {session_identity(owner): owner for owner in owners}
    try:
        for row in rows:
            if (row.get('roundId') != binding['roundId'] or row.get('generation') != binding['generation']
                    or row.get('source') != 'receiver'):
                continue
            for report in row.get('windows', []):
                key = (session_identity(report['binding']), report.get('direction'))
                job, owner = jobs.get(key), owners_by_id.get(key[0])
                if job is None or owner is None:
                    continue
                expected = {**owner, 'ip': owner['ueIp'], 'generation': binding['generation']}
                if not _same_binding(expected, report['binding']) or not _same_binding(job['binding'], report['binding']):
                    continue
                # Exact immutable job values and original report clock remain
                # mandatory even while newer observation metadata is in flight.
                validate_window(dict(job, binding=report['binding']), report, now=now,
                                maximum_age=job.get('maximum_age', EVIDENCE_MAX_AGE_SECONDS), allow_zero=True)
                receipts[key] += 1
                if not job['offered_mbps'] * .8 <= report['offeredObservedMbps'] <= job['offered_mbps'] * 1.2:
                    limited = True
        complete = bool(wanted and set(receipts) == wanted and all(v == 1 for v in receipts.values()))
        return complete, limited
    except (ValueError, TypeError, KeyError, RoundRuntimeBlocked):
        return False, limited


def scenario_readiness(snapshot, native, *, now=None):
    snapshot = completed_observation(snapshot, now=now)
    binding = {key: snapshot.get(key) for key in ('roundId', 'generation', 'requestId')}
    binding['scenarioId'] = binding['roundId']
    checks = dict.fromkeys(('nativeFresh', 'registered', 'pduEstablished', 'approvedGnb',
                            'trafficJobsStarted', 'receiverWindowFresh'), False)
    blockers, warnings = [], []
    requested = snapshot.get('allocation', {}).get('total', 0)
    def block(code, detail):
        blockers.append(dict(code=code, detail=detail))
    active = (bool(binding['roundId']) and binding['generation'] is not None and requested > 0
              and snapshot.get('stage') not in ('completed', 'cleaning', 'results_ready')
              and not snapshot.get('cancelRequested') and snapshot.get('executionOutcome') != 'failed')
    if not active:
        block('scenario_not_running', 'An active scenario must own the requested traffic')
    try:
        owners, observed = session_rows(snapshot), session_rows(native)
        by_id = {session_identity(row): row for row in observed}
        owner_ids = [session_identity(row) for row in owners]
        exact = (bool(owners) and len(by_id) == len(observed) and len(set(owner_ids)) == len(owners)
                 and (set(owner_ids) <= set(by_id) if snapshot.get('fleetLease') else set(owner_ids) == set(by_id))
                 and len({row['supi'] for row in owners}) == requested)
        if native.get('populationRevision', 0) != snapshot.get('populationRevision', 0):
            exact = False
        for owner in owners:
            row = by_id.get(session_identity(owner), {})
            for key in ('supi', 'podUid', 'sessionId', 'upf', 'slice', 'smContextRef', 'pfcpSeid',
                        'dnn', 'upfEpoch', *IDENTITY_FIELDS):
                if key not in {'ueIp', 'tun'} and key in owner and row.get(key) != owner[key]:
                    exact = False
            if (row.get('ueIp', row.get('ip')) != owner.get('ueIp', owner.get('ip'))
                    or row.get('tun', row.get('interface')) != owner.get('tun', owner.get('interface'))):
                exact = False
        checks['nativeFresh'] = bool(exact and native.get('generation') == binding['generation']
                                     and fresh(native.get('observedAt'), now) and not native.get('errors'))
        devices = {row.get('supi'): row for row in native.get('perUe', [])}
        checks['registered'] = bool(exact and all(devices.get(r['supi'], {}).get('registered') is True for r in owners))
        checks['pduEstablished'] = bool(exact and all(devices.get(r['supi'], {}).get('pduEstablished') is True for r in owners))
    except (ValueError, TypeError, KeyError):
        owners, observed, owner_ids, by_id = [], [], [], {}
    spatial = (snapshot.get('connectivityEvidence') or {}).get('spatialRan') or {}
    if snapshot.get('spatialDemand'):
        rows = spatial.get('bindings', [])
        expected = {r.get('supi'): r for r in snapshot.get('perUe', [])}
        checks['approvedGnb'] = bool(spatial.get('source') == 'native-free-ran-ue-context+reciprocal-ngap-sctp'
            and spatial.get('generation') == binding['generation']
            and spatial.get('topologyRevision') == snapshot['spatialDemand'].get('topologyRevision')
            and fresh(spatial.get('observedAt'), now) and len(rows) == requested
            and len({r.get('supi') for r in rows}) == requested
            and {r.get('supi') for r in rows} == set(expected)
            and all(r.get('gnbId') and r.get('gnbPodUid') and r.get('servingCellId') and fresh(r.get('observedAt'), now)
                    and r.get('demandGroupId') == expected[r['supi']].get('demandGroupId') for r in rows))
    else:
        checks['approvedGnb'] = ran_connected(native, now)
    # Journals precede native execution; a matching receiver receipt proves the
    # reserved job really started. An unexecuted journal alone is insufficient.
    jobs = {}
    owners_by_supi = {row.get('supi'): row for row in owners}
    for entry in snapshot.get('actions', []):
        if entry.get('kind') != 'traffic_window':
            continue
        for job in entry.get('jobs', []):
            if isinstance(job, dict) and isinstance(job.get('binding'), dict):
                jobs[(session_identity(job['binding']), job.get('direction'))] = job
    wanted = {(identity, direction) for identity in owner_ids for direction in ('ul', 'dl')}
    complete, offered_limited = _receipts(snapshot.get('measurements', []), jobs, owners, wanted, binding, now)
    checks['trafficJobsStarted'] = complete
    checks['receiverWindowFresh'] = complete
    reasons = {'nativeFresh': ('native_identity_unavailable', 'Fresh exact native session identities are required'),
        'registered': ('ue_registration_incomplete', 'Every requested UE must be registered'),
        'pduEstablished': ('pdu_incomplete', 'Every requested UE must have an established PDU'),
        'approvedGnb': ('approved_gnb_unavailable', 'Fresh native approved gNB attachment evidence is required'),
        'trafficJobsStarted': ('traffic_jobs_incomplete', 'Both specified UL and DL jobs must have started'),
        'receiverWindowFresh': ('receiver_window_unavailable', 'Fresh exact UL and DL receiver windows are required')}
    for key, passed in checks.items():
        if not passed:
            block(*reasons[key])
    if offered_limited:
        block('traffic_generator_limited', 'Actual sender load must be positive and within 80% to 120% of requested load; readiness is blocked')
    # The batch protocol retains its calibrated sender-load gate. Expose its
    # fixed durable code instead of misreporting a missing network receiver.
    batch_limited = any(entry.get('code') == 'batch.offered_load_mismatch'
        for entry in snapshot.get('actions', []) if isinstance(entry, dict))
    if batch_limited:
        block('traffic_generator_limited', 'Batch sender could not provide the configured offered load; readiness is blocked')
    ready = active and all(checks.values()) and not offered_limited and not batch_limited
    return dict(schemaVersion='cityverse.scenario-readiness/v1', **binding,
        **{key: snapshot[key] for key in ('operationProgress', 'cleanupProgress') if key in snapshot},
        populationRevision=snapshot.get('populationRevision', 0), ready=ready,
        status='traffic_generator_limited' if offered_limited or batch_limited or warnings else 'ready' if ready else 'not_ready',
        requestedUes=requested, observedUes=len({r.get('supi') for r in observed}),
        checks=checks, blockers=blockers, warnings=warnings, binding=binding)

from backend.onprem.core.time_codec import COMMISSION_NO_SKEW_WINDOW, age_fresh
from dataclasses import asdict
from dataclasses import dataclass
from uuid import NAMESPACE_URL
from uuid import uuid5
import time


def owns_lease(recorded,lease):
    """Renewal may change validity/revision, never native fleet ownership."""
    return lease_renewal_follows(ServiceIntentTrafficLease.from_dict(recorded),lease)


def lease_identity(lease):
    """Immutable ownership; a renewal is not a new launch or request."""
    from backend.onprem.core.errors import ContractError
    if type(lease) is not ServiceIntentTrafficLease:
        raise ContractError('Trusted typed service traffic lease required')
    return {key: getattr(lease, key) for key in
        ('lease_id', 'intent_id', 'owner_id', 'operation_id', 'request_id', 'valid_from')}


def lease_renewal_follows(before, after):
    """Pure lineage check, never authority to renew or reactivate a lease."""
    return (lease_identity(before) == lease_identity(after)
        and after.intent_revision >= before.intent_revision and after.valid_until >= before.valid_until)


@dataclass(frozen=True)
class ServiceIntentTrafficLease:
    lease_id: str
    intent_id: str
    intent_revision: int
    owner_id: str
    operation_id: str
    request_id: str
    valid_from: float
    valid_until: float

    def __post_init__(self):
        from backend.onprem.core.errors import ContractError
        from backend.onprem.domain.intents.contracts import required
        from backend.onprem.domain.intents.contracts import timestamp
        for field in ('lease_id','intent_id','owner_id','operation_id','request_id'):
            required(getattr(self,field),field)
        if type(self.intent_revision) is not int or self.intent_revision<1:
            raise ContractError('Invalid traffic lease intent revision')
        object.__setattr__(self,'valid_from',timestamp(self.valid_from))
        object.__setattr__(self,'valid_until',timestamp(self.valid_until))
        if self.valid_until<=self.valid_from:
            raise ContractError('Invalid traffic lease validity')

    @classmethod
    def issue(cls,intent,owner,operation_id,request_id):
        identity=json.dumps([intent.intent_id,intent.revision,owner,operation_id,request_id])
        return cls(str(uuid5(NAMESPACE_URL,identity)),intent.intent_id,intent.revision,owner,operation_id,
                   request_id,intent.valid_from,intent.valid_until)

    def active(self,now):
        return self.valid_from<=now<self.valid_until

    def to_dict(self):
        return asdict(self)

    @classmethod
    def from_dict(cls,value):
        from backend.onprem.core.errors import ContractError
        if not isinstance(value,dict) or set(value)!=set(cls.__dataclass_fields__):
            raise ContractError('Invalid durable service traffic lease')
        return cls(**value)


@dataclass(frozen=True)
class IntentTrafficRestoration:
    lease_id: str
    intent_id: str
    intent_revision: int
    owner_id: str
    operation_id: str
    request_id: str
    release_operation_id: str
    observed_at: float
    restored: bool = True
    source: str = 'intent-service-owner-safe-release/v1'

    @classmethod
    def for_lease(cls,lease,release_operation_id):
        """Called privately only after IntentService proves full native restoration."""
        return cls(**{k:lease.to_dict()[k] for k in ('lease_id','intent_id','intent_revision',
            'owner_id','operation_id','request_id')},release_operation_id=release_operation_id,
            observed_at=time.time())

    def validate(self,lease,now):
        from backend.onprem.core.errors import ContractError
        from backend.onprem.domain.intents.contracts import required
        from backend.onprem.domain.intents.contracts import timestamp
        if self.source!='intent-service-owner-safe-release/v1' or self.restored is not True:
            raise ContractError('Native intent restoration has not completed')
        required(self.release_operation_id,'release_operation_id')
        for field in ('lease_id','intent_id','intent_revision','owner_id','operation_id','request_id'):
            if getattr(self,field)!=getattr(lease,field):
                raise ContractError('Restoration does not own this traffic lease')
        if not age_fresh(now-timestamp(self.observed_at), COMMISSION_NO_SKEW_WINDOW):
            raise ContractError('Intent restoration proof is stale')

    def to_dict(self):
        return asdict(self)


@dataclass(frozen=True)
class IntentTrafficDrainPermit:
    """Quiesced admission/policy authority, explicitly not final restoration."""
    lease_id: str
    intent_id: str
    intent_revision: int
    owner_id: str
    operation_id: str
    request_id: str
    release_operation_id: str
    observed_at: float
    source: str = 'intent-service-quiesced/v1'
    policies_restored: bool = True
    admissions_closed: bool = True

    def validate(self,lease,now):
        from backend.onprem.core.errors import ContractError
        if (self.source!='intent-service-quiesced/v1' or self.policies_restored is not True
                or self.admissions_closed is not True):
            raise ContractError('Native policy/admission quiescence is not confirmed')
        # Reuse lineage/freshness checks with the distinct final-proof source;
        # the typed drain permit itself is never accepted by final release.
        final=IntentTrafficRestoration(**{k:v for k,v in self.to_dict().items()
            if k in IntentTrafficRestoration.__dataclass_fields__ and k!='source'})
        final.validate(lease,now)

    @classmethod
    def for_lease(cls,lease,release_operation_id):
        values=IntentTrafficRestoration.for_lease(lease,release_operation_id).to_dict()
        return cls(**{k:v for k,v in values.items() if k not in {'restored','source'}})

    def to_dict(self):
        return asdict(self)
