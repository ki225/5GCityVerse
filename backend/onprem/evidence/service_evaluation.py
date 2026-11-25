"""Shared contract for service evaluation evidence and its canonical digest."""
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
import math

from backend.onprem.errors import ContractError


def digest(value):
    try:
        raw = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                         allow_nan=False).encode("utf-8")
    except (TypeError, ValueError, RecursionError, UnicodeError) as exc:
        raise ContractError("discussion_invalid_json") from exc
    return hashlib.sha256(raw).hexdigest()


def instant(value):
    if isinstance(value, datetime):
        result = value
    elif isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value):
        result = datetime.fromtimestamp(value, timezone.utc)
    elif isinstance(value, str):
        try:
            result = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ContractError("discussion_invalid_timestamp") from exc
    else:
        raise ContractError("discussion_invalid_timestamp")
    if result.tzinfo is None or result.utcoffset() is None:
        raise ContractError("discussion_naive_timestamp")
    return result.astimezone(timezone.utc)


def validate_evaluation_evidence(value, *, now, proposal_digest, context_digest, canonical=None, managed_binding=None):
    """Fail closed on stale, partial, rebound or assertion-only effect bundles.

    receiver-domain/v1 cannot certify mutation continuity. Keeping the complete
    unknown preservation rows is intentional; adding another proof domain needs
    its own system evaluator, never a changed model flag.
    """
    if type(value) is not dict:
        raise ContractError('service_evaluation_required')
    managed = None
    if managed_binding is not None:
        from backend.onprem.intents.domain.contracts import scenario_native_intent_binding
        scenario_native_intent_binding(managed_binding)
        managed = managed_binding
        if (managed['state']!='bound' or value.get('managedIntentBindingDigest')!=managed['bindingDigest']
                or value.get('validUntil') is not None):
            raise ContractError('service_evaluation_binding_invalid')
    payload={k:v for k,v in value.items() if k!='evidenceDigest'}
    if (value.get('schemaVersion')!='cityverse.service-evaluation-evidence/v1'
        or value.get('evaluatorVersion') not in ({'receiver-domain/v1','qos-trial/v1'} if managed else {'receiver-domain/v1'})
        or value.get('authorization')!='deny-mutation'
        or value.get('proposalDigest')!=proposal_digest or value.get('contextDigest')!=context_digest
        or value.get('evidenceDigest')!=digest(payload)
        or not instant(value.get('evaluatedAt'))<=instant(now)
        or not (managed is not None or instant(now)<instant(value.get('validUntil')))
        or canonical is not None and value.get('canonicalDigest')!=digest(canonical)):
        raise ContractError('service_evaluation_binding_invalid')
    protected=value.get('protectedServices');predictions=value.get('servicePredictions')
    coverage=value.get('coverage',{})
    if (type(protected) is not list or type(predictions) is not list
        or type(value.get('sourceEvaluations')) is not list or type(value.get('assumptions')) is not list
        or type(coverage.get('complete')) is not bool or type(coverage.get('reasonCodes')) is not list):
        raise ContractError('service_evaluation_shape_invalid')
    ids=[r.get('demandId') for r in protected]
    affected=value.get('affectedServiceIds')
    if (any(not isinstance(i,str) or not i for i in ids) or len(ids)!=len(set(ids))
        or type(affected) is not list or len(affected)!=len(set(affected)) or set(ids)!=set(affected)):
        raise ContractError('protected_universe_invalid')
    if canonical is not None and not {d['demandId'] for d in canonical.get('serviceDemands',[])}<=set(ids):
        raise ContractError('canonical_protection_coverage_incomplete')
    if coverage['complete']:
        sources=value['sourceEvaluations']
        refs=set().union(*(set(s.get('nativeSessionRefs',[])) for s in sources))
        if (not protected or not sources or not refs
            or coverage.get('nativeSessions')!=len(refs)
            or coverage.get('classifiedNativeSessions')!=len(refs)
            or any(not s.get('nativeUniverseRef') or instant(s.get('nativeUniverseValidUntil'))<(
                instant(now) if managed else instant(value['validUntil'])) for s in sources)):
            raise ContractError('native_service_universe_unproven')
    expected={(d['demandId'],t['targetId']):t for d in (canonical or {}).get('serviceDemands',[])
        for t in (d.get('resolvedQualityProfile') or {}).get('targets',[])}
    seen=set()
    until=instant(now) if managed else instant(value['validUntil'])
    def row_current(row):
        return row.get('validUntil') is None if managed else instant(row.get('validUntil'))>=until
    for row in predictions:
        pair=(row.get('demandId'),row.get('targetId'))
        if (pair in seen or row.get('status') not in {'supported','violated','unknown'}
            or not row_current(row) or not isinstance(row.get('reasonCodes'),list)
            or row.get('definitionRef')!=(row.get('target') or {}).get('measurementDefinitionRef')
            or canonical is not None and (pair not in expected or row.get('target')!=expected[pair])):
            raise ContractError('service_prediction_invalid')
        seen.add(pair)
        if row['status']!='unknown':
            # Positive receiver inference must carry the exact native/calibrated
            # domain and source refs. A bare model assertion is not a proof.
            domains=row.get('calibrationDomains') or []
            refs=row.get('evidenceRefs') or []
            sources=[s for s in value['sourceEvaluations'] if s.get('status')=='verified']
            target=row['target']
            if (row['status']!='supported' or target.get('metric')!='app_received_bps'
                or target.get('measurementDefinitionRef')!='app-rate-v1'
                or target.get('unit')!='bps' or target.get('statistic')!='mean'
                or target.get('comparator')!='gte' or target.get('direction') not in {'UL','DL'}
                or type(target.get('threshold')) not in (int,float) or not math.isfinite(target['threshold'])
                or not domains or not refs or not sources or any(
                type(d.get('lowerBoundBps')) not in (int,float) or not math.isfinite(d['lowerBoundBps'])
                or d['lowerBoundBps']<target['threshold'] or
                not any(s.get('actionId')==d.get('actionId') and s.get('targetId')==d.get('targetId')
                    and s.get('verifiedDomain')==d.get('nativeDomain') and s.get('evidenceRefs')
                    and instant(s.get('validUntil'))>=until for s in sources) for d in domains)):
                raise ContractError('service_prediction_source_missing')
    required_predictions = set() if value.get('evaluatorVersion') == 'qos-trial/v1' else set(expected)
    if canonical is not None and seen!=required_predictions:
        raise ContractError('service_prediction_coverage_incomplete')
    for row in protected:
        if (row.get('status')!='unknown' or not row_current(row)
            or not isinstance(row.get('reasonCodes'),list)):
            raise ContractError('preservation_domain_not_calibrated')
    return deepcopy(value)
