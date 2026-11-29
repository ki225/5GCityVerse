"""System-owned, read-only city demand candidate assessment.

The caller owns canonical/context and collects trusted checks through system
ports. Never pass the model's claimed proofs as ``trusted_checks``. This module
does not reserve resources, mutate policy or issue executor authorization.
"""
from collections import defaultdict
from copy import deepcopy
import math

from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.quality_targets import MEASURED_AFTER_METRICS, MEASURED_AFTER_REASON
from backend.onprem.domain.evidence.observations import digest, instant, validate_evaluation_evidence
from backend.onprem.intents.planning.discussion_contracts import (
    validate_knowledge_source,
    current_managed_proposal_source,
)


UPF_ACTIONS = frozenset({"add_upf", "place_nf", "resize_nf", "drain_and_remove", "assign_sessions", "update_qos"})
RESOURCE_ACTIONS = frozenset({"add_upf", "place_nf", "resize_nf"})
FORBIDDEN_PARAMETERS = frozenset({"command", "script", "manifest", "callback_url", "qualityLevel", "qualityTargets",
    "offeredTraffic", "targetSendRateBps", "continuityRequirement", "allow_session_rebuild"})


def _check(checks, name, result, reason=None, refs=()):
    checks.append({"id": name, "result": result, "reasonCodes": [reason] if reason else [],
                   "evidenceRefs": sorted(set(refs))})


def _state(checks):
    return "infeasible" if any(row["result"] == "fail" for row in checks) else "unknown" if not checks or any(
        row["result"] == "unknown" for row in checks) else "feasible"


def _refs(value):
    return value if type(value) is list and value and all(isinstance(ref, str) and ref.strip() for ref in value) else []


def _number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def _single_qos_trial(actions):
    return (isinstance(actions, list) and len(actions) == 1 and isinstance(actions[0], dict)
            and actions[0].get('kind') == 'update_qos'
            and isinstance(actions[0].get('session_keys'), (list, tuple)) and len(actions[0]['session_keys']) == 1)


def _multi_qos_measured_after(actions):
    """A managed update_qos plan beyond one session has no qos-trial evaluator.

    Several update_qos actions, or one update_qos action over several sessions.

    Its uncalibrated rate targets are judged like RTT/loss: execute, then measure
    (the runner keeps or restores each session on its own measured objective and
    the next round decides again). Capacity, policy and existing-claim checks still
    veto; a calibrated 'violated' prediction still fails.
    """
    return (isinstance(actions, list) and bool(actions)
            and all(isinstance(a, dict) and a.get('kind') == 'update_qos' for a in actions)
            and not _single_qos_trial(actions))


def _trusted(proposal, context, raw, now, managed_binding=None):
    if type(raw) is not dict:
        return None
    try:
        lifetime_valid=(raw.get('validUntil') is None
            and raw.get('managedIntentBindingDigest')==managed_binding['bindingDigest']) if managed_binding else (
            instant(now)<instant(raw.get('validUntil')))
        if (raw.get("proposalDigest") != digest(proposal) or raw.get("contextDigest") != digest(context)
                or not instant(raw.get("checkedAt")) <= instant(now)
                or not lifetime_valid):
            return None
    except (ContractError, ValueError, OverflowError):
        return None
    return raw


def _native_city_binding(row, native):
    """Join the existing city generation to exactly one native PDU incarnation."""
    import json
    key=row.get('key') or {}
    try:
        smf,_,epoch=json.loads(key['generation'])
    except (KeyError,TypeError,ValueError):
        return None
    matches=[s for s in native.values() if s.key.established_epoch==epoch
        and s.key.pdu_session_id==key.get('pduSessionId') and s.smf_id==smf]
    return matches[0] if len(matches)==1 else None


def _receiver_domain(window, path, target, source, session, demand_flow):
    """Reconstruct raw bytes and bind the measured route to one actual flow."""
    interval=window.get('receiverInterval') or {}
    route=window.get('serviceRoute') or {}
    fields=('session_key','upf_target_id','upf_epoch','application_instance_id',
        'application_pod_uid','endpoint_id','endpoint_revision','address','receiver_address','port','protocol')
    start,end=interval.get('source_start'),interval.get('source_end')
    count=interval.get('bytes')
    if (not all(_number(v) for v in (start,end,count)) or end<=start
        or interval.get('source_clock_verified') is not True
        or (start,end)!=(window['windowStart'],window['windowEnd'])
        or abs(count*8/(end-start)-window['receivedBps'])>max(1,window['receivedBps']*1e-6)
        or (end-start)*1000<target['windowMs']
        or not window.get('endpoint') or not window.get('receiverPodUid')
        or window['endpoint']!=path.get('endpoint',path.get('address'))
        or window['receiverPodUid']!=path.get('receiver_pod_uid',path.get('application_pod_uid'))
        or str(route.get('protocol')).lower() != 'udp'
        or any(route.get(k) is None or route.get(k)!=path.get(k) for k in fields)
        or demand_flow.get('endpointId')!=path.get('endpoint_id')
        or demand_flow.get('endpointRevision')!=path.get('endpoint_revision')
        or demand_flow.get('applicationInstanceId')!=path.get('application_instance_id')
        or session.upf_id != source.get('verifiedDomain', {}).get(
            'logicalTargetId', source['calibrationDomain']['targetId'])):
        return None
    return dict(actionId=source['actionId'],targetId=source['targetId'],
        nativeDomain=deepcopy(source.get('verifiedDomain',{})),
        resourceClass=deepcopy(source['calibrationDomain']['resourceClass']),
        sessionRef='session-sha256:'+digest(session.key.token),
        flowRef=demand_flow['flowId'],endpointId=path['endpoint_id'],
        windowStart=start,windowEnd=end,lowerBoundBps=window['lowerBoundBps'])


def produce_service_evaluation(proposal, *, canonical, context, native_snapshot, sources=(), now,
                               managed_intent=None, managed_intent_guard=None):
    """System-only finite experimental inference, not a model prediction port.

    Sources come from NativeCalibrationSourceGuard, not proposal parameters.
    An empirical UDP receiver lower bound says nothing about RTT/loss or the
    interruption caused by resizing. Outside the exact measured domain we
    retain a complete unknown row, including for services outside canonical.
    """
    checked=instant(now)
    identity=context.get('identityAndVersion',{})
    limits=['empirical-lower-bound-not-confidence-guarantee','no-extrapolation',
        'UDP-iperf3-application-receiver-only','no-RTT-loss-or-resize-continuity-proof']
    managed=(current_managed_proposal_source(managed_intent,managed_intent_guard,canonical=canonical,context=context)
        if managed_intent is not None else None)
    if managed and proposal.get('expires_at') is not None:
        raise ContractError('scenario_managed_data_ttl_forbidden')
    deadlines=[] if managed else [instant(identity['validUntil']),instant(proposal['expires_at'])]
    verified=[s for s in sources if s.get('status')=='verified' and instant(s['validUntil'])>checked]
    deadlines.extend(instant(s['validUntil']) for s in verified)
    deadlines.extend(instant(s['nativeUniverseValidUntil']) for s in sources if s.get('nativeUniverseValidUntil'))
    until=None if managed else min(deadlines)
    until_record=None if managed else until.isoformat()
    fresh=(instant(identity['observedAt'])<=checked and (managed is not None or checked<until)
        and context.get('dataQuality',{}).get('identitiesConsistent') is True
        and math.isfinite(native_snapshot.observed_at) and native_snapshot.observed_at<=checked.timestamp()
        and (managed is not None or checked.timestamp()-native_snapshot.observed_at<native_snapshot.maximum_age_seconds))
    observed=context.get('observedCityState',{})
    native={s.key.token:s for s in native_snapshot.sessions}
    city_sessions=observed.get('sessions') or []
    realizations=observed.get('serviceRealizations') or []
    predictions=[]
    qos_trial = managed is not None and _single_qos_trial(proposal.get('actions'))
    for demand in ([] if qos_trial else canonical.get('serviceDemands',[])):
        did=demand['demandId']
        sessions=[s for s in city_sessions if (s.get('key') or {}).get('ueId')==demand.get('ueId')
            and s.get('serviceId')==demand.get('serviceId')]
        bindings=[_native_city_binding(s,native) for s in sessions]
        actual=[r for r in realizations if r.get('demandId')==did and r.get('bindingStatus')=='bound']
        flow_refs=actual[0].get('flowRefs',[]) if len(actual)==1 else []
        demand_flows=[f for f in observed.get('flows',[]) if f.get('flowId') in flow_refs
            and any(f.get('sessionKey')==s.get('key') for s in sessions)]
        for target in (demand.get('resolvedQualityProfile') or {}).get('targets',[]):
            row=dict(demandId=did,targetId=target.get('targetId'),target=deepcopy(target),
                definitionRef=target.get('measurementDefinitionRef'),status='unknown',
                validUntil=until_record,evidenceRefs=[],reasonCodes=['service_effect_calibration_unavailable'],
                predictionScope='same-domain-empirical-receiver-lower-bound',calibrationDomains=[])
            predictions.append(row)
            supported_target=(target.get('metric')=='app_received_bps' and target.get('unit')=='bps'
                and target.get('statistic')=='mean' and target.get('comparator')=='gte'
                and target.get('measurementDefinitionRef')=='app-rate-v1'
                and target.get('direction') in {'UL','DL'} and _number(target.get('threshold'))
                and _number(target.get('windowMs')) and target['windowMs']>0
                and (demand.get('resolvedTraffic') or {}).get('protocol')=='udp')
            if target.get('metric') in MEASURED_AFTER_METRICS:
                # No effect model for RTT/loss: never 'supported'; judged on the measured echo probe after execution.
                row['reasonCodes']=[MEASURED_AFTER_REASON];row['predictionScope']='measured-after-execution';continue
            if not supported_target:
                row['reasonCodes']=['metric_definition_or_protocol_outside_calibrated_domain'];continue
            if (not fresh or len(actual)!=1 or len(flow_refs)!=1 or len(demand_flows)!=1
                or not bindings or any(s is None for s in bindings)):
                row['reasonCodes']=['current_demand_session_binding_missing_or_stale'];continue
            values=[];refs=[];domains=[]
            for session in bindings:
                candidates=[]
                for source in verified:
                    for trial in source['trials']:
                        if session.key.token not in trial['loadShape']['session_keys']:continue
                        windows=[w for w in trial['receivers'] if w['sessionKey']==session.key.token
                            and w['direction']==target['direction'].lower()]
                        paths=[p for p in native_snapshot.path_evidence if p.get('session_key')==session.key.token]
                        if len(windows)!=1 or len(paths)!=1:continue
                        w,p=windows[0],paths[0]
                        domain=_receiver_domain(w,p,target,source,session,demand_flows[0])
                        if domain is None:
                            continue
                        candidates.append(w['lowerBoundBps'])
                        refs.extend([*source['evidenceRefs'],trial['evidenceRef']])
                        domain.update(loadShapeDigest=digest(trial['loadShape']),cohortDigest=digest(trial['cohort']))
                        domains.append(domain)
                if candidates:values.append(min(candidates))
            row['calibrationDomains']=domains
            row['evidenceRefs']=sorted(set(refs))
            if len(values)==len(bindings) and min(values)>=target['threshold']:
                row.update(status='supported',reasonCodes=[])
            else:row['reasonCodes']=['exact_receiver_domain_missing_or_lower_bound_insufficient']
    # Include every session sharing an affected path OR host, not merely the
    # candidate's demands. Missing native-to-city classification remains visible.
    target_ids={a.get('target_id') for a in proposal.get('actions',[])}
    if qos_trial:
        target_ids.update(s['qosBounds']['logicalUpfId'] for s in sources if s.get('status') == 'trial_supported')
    target_ids.update(s.get('calibrationDomain',{}).get('targetId') for s in verified)
    target_ids.update(s['verifiedDomain']['logicalTargetId'] for s in verified
        if s.get('verifiedDomain', {}).get('logicalTargetId'))
    nfs=observed.get('nfInstances') or []
    hosts={n.get('hostRef') for n in nfs if n.get('instanceId') in target_ids}
    from backend.onprem.domain.intents.managed_actions import TOPOLOGY_ACTION_KINDS
    if managed and any(a.get('kind') in TOPOLOGY_ACTION_KINDS for a in proposal.get('actions', ())):
        # A new facility or a UE is not an observed NF instance. In the single-host
        # deployment every session on that host shares the capacity changed by placement.
        host_rows = context.get('derivedViews', {}).get('resourceCarrying', {}).get('hosts', [])
        host = host_rows[0].get('hostId') if len(host_rows) == 1 else None
        hosts = {host} if host and nfs and all(n.get('hostRef') == host for n in nfs) else set()
    affected_nfs={n.get('instanceId') for n in nfs if n.get('hostRef') in hosts}|target_ids
    mapped={b.key.token for s in city_sessions if (b:=_native_city_binding(s,native)) is not None}
    native_refs=set().union(*(set(s.get('nativeSessionRefs',[])) for s in sources))
    mapped_refs={digest(k) for k in mapped}
    universe_current=bool(sources) and all(s.get('nativeUniverseRef') and
        s.get('nativeUniverseValidUntil',0)>checked.timestamp() for s in sources)
    coverage=(fresh and universe_current and bool(hosts) and bool(city_sessions) and all(context.get('dataQuality',{}).get('completeCensus',{}).get(k)
        for k in ('nf_instances','sessions','flows')) and set(native)<=mapped and native_refs<=mapped_refs)
    protected=[]
    for s in city_sessions:
        path={p.get('instanceId') for p in s.get('upfPath',[])}|{s.get('smfInstanceId')}
        if hosts and not path&affected_nfs:continue
        key=s.get('key') or {}
        demands=[d['demandId'] for d in canonical.get('serviceDemands',[]) if
            d.get('ueId')==key.get('ueId') and d.get('serviceId')==s.get('serviceId')]
        ids=demands or ['external-service:'+str(s.get('serviceId'))+':'+digest(key)]
        for did in ids:
            protected.append(dict(demandId=did,serviceId=s.get('serviceId'),sessionRef=digest(key),
                scope='shared-path-or-host',status='unknown',validUntil=until_record,evidenceRefs=[],
                reasonCodes=['resize_continuity_not_calibrated','complete_service_guarantees_not_proven']))
    existing={r['demandId'] for r in protected}
    for d in canonical.get('serviceDemands',[]):
        if d['demandId'] not in existing:
            protected.append(dict(demandId=d['demandId'],serviceId=d.get('serviceId'),status='unknown',
                validUntil=until_record,evidenceRefs=[],reasonCodes=['affected_service_scope_unresolved']))
    for key in sorted(set(native)-mapped):
        protected.append(dict(demandId='unclassified-native-service:'+digest(key),status='unknown',
            validUntil=until_record,evidenceRefs=[],reasonCodes=['native_service_contract_unclassified']))
    for ref in sorted(native_refs-mapped_refs-{digest(k) for k in set(native)-mapped}):
        protected.append(dict(demandId='unclassified-native-service:'+ref,status='unknown',
            validUntil=until_record,evidenceRefs=[],reasonCodes=['native_service_contract_unclassified']))
    answer=dict(schemaVersion='cityverse.service-evaluation-evidence/v1',evaluatorVersion='receiver-domain/v1',
        proposalDigest=digest(proposal),contextDigest=digest(context),canonicalDigest=digest(canonical),
        inputContextDigest=digest({k:v for k,v in context.items() if k!='discussion'}),
        evaluatedAt=checked.isoformat(),validUntil=until_record,servicePredictions=predictions,
        protectedServices=protected,affectedServiceIds=sorted(r['demandId'] for r in protected),
        coverage=dict(complete=coverage,nativeSessions=max(len(native),len(native_refs)),classifiedNativeSessions=len(set(native)&mapped),
            reasonCodes=[] if coverage else ['affected_universe_incomplete_or_stale']),
        sourceEvaluations=[{k:deepcopy(v) for k,v in s.items() if k not in {'trials','calibrationDomain'}} for s in sources],
        assumptions=limits,authorization='deny-mutation')
    if managed:
        if qos_trial:
            answer.update(evaluatorVersion='qos-trial/v1', assumptions=['receiver-effect-measured-after-action'])
        answer['managedIntentBindingDigest']=managed['bindingDigest']
        if current_managed_proposal_source(managed_intent,managed_intent_guard,canonical=canonical,context=context)!=managed:
            raise ContractError('scenario_managed_current_binding_required')
    answer['evidenceDigest']=digest(answer)
    return answer


def bind_proposal(proposal, *, canonical, context, now, managed_intent=None, managed_intent_guard=None):
    """Check both whole-city source identity and exact native proposal binding."""
    checks = []
    identity = context.get("identityAndVersion", {})
    city_ref, scenario_ref = canonical.get("cityDefinitionRef", {}), canonical.get("scenarioDemandRef", {})
    bound = (identity.get("cityId") == city_ref.get("cityId") and identity.get("configRevision") == city_ref.get("revision")
        and identity.get("scenarioRunId") == scenario_ref.get("scenarioRunId") and identity.get("scenarioRevision") == scenario_ref.get("revision")
        and identity.get("intentId") == canonical.get("intentId") and identity.get("intentRevision") == canonical.get("revision", scenario_ref.get("revision"))
        and bool(identity.get("snapshotRevision")) and bool(identity.get("decisionRoundId")))
    _check(checks, "city-source-binding", "pass" if bound else "unknown", None if bound else "version_changed")
    source = context.get("cityIntent", {})
    unchanged = (source.get("serviceDemands") == canonical.get("serviceDemands")
        and source.get("hardConstraints") == canonical.get("hardConstraints"))
    _check(checks, "immutable-demand-contract", "pass" if unchanged else "unknown", None if unchanged else "version_changed")
    native = canonical.get("nativeIntentRef", {"id": canonical.get("intentId"), "revision": canonical.get("revision", scenario_ref.get("revision"))})
    matching = (proposal.get("intent_id") == native.get("id") and proposal.get("intent_revision") == native.get("revision")
        and proposal.get("observation_id") == canonical.get("nativeObservationId", identity.get("snapshotRevision")))
    _check(checks, "proposal-binding", "pass" if matching else "unknown", None if matching else "version_changed")
    try:
        if managed_intent is not None:
            current_managed_proposal_source(managed_intent,managed_intent_guard,canonical=canonical,context=context)
            fresh=(proposal.get('expires_at') is None and instant(identity.get('observedAt'))<=instant(now)
                and proposal.get('intent_id')==managed_intent.intent_id
                and proposal.get('intent_revision')==managed_intent.revision)
        else:
            fresh = (instant(identity.get("observedAt")) <= instant(now) < instant(identity.get("validUntil"))
                     and instant(now) < instant(proposal.get("expires_at")))
    except (ContractError, ValueError, OverflowError):
        fresh = False
    quality = context.get("dataQuality", {})
    if not quality.get("identitiesConsistent"):
        _check(checks, "observation-identity", "unknown", "observation_conflicting")
    _check(checks, "observation-validity", "pass" if fresh else "unknown", None if fresh else "observation_stale")
    if canonical.get("resolutionStatus") != "ready":
        _check(checks, "resolved-targets", "unknown", "target_definition_missing")
    return checks


def _native_rows(context, proposal_target_bindings=None):
    rows=context.get('observedCityState',{}).get('nfInstances',[]) or []
    if proposal_target_bindings is None:
        return {row.get('instanceId',row.get('instance_id')):row for row in rows}
    # Only the planner's private closure supplies this server-derived tuple.
    # Empty/missing alias evidence is not permission to fall back to names.
    if (type(proposal_target_bindings) is not tuple or any(type(row) is not tuple or len(row)!=6
            or any(type(value) is not str or not value for value in row) for row in proposal_target_bindings)):
        raise ContractError('invalid_server_proposal_target_bindings')
    pods=[row[0] for row in proposal_target_bindings]
    logicals=[row[1] for row in proposal_target_bindings]
    if len(set(pods))!=len(pods) or len(set(logicals))!=len(logicals):
        raise ContractError('ambiguous_server_proposal_target_bindings')
    aliases={}
    for pod,logical,uid,epoch,container,version in proposal_target_bindings:
        matches=[row for row in rows if uid in (row.get('podUids',row.get('pod_uids',[])) or [])]
        if len(matches)!=1:
            continue
        row=matches[0]
        if (row.get('instanceId',row.get('instance_id'))==logical
                and row.get('nfType',row.get('nf_type'))=='UPF'
                and row.get('podUids',row.get('pod_uids'))==[uid]
                and row.get('incarnation')==epoch):
            aliases[pod]=row
    return aliases


def check_actions(proposal, *, canonical, context, capability_checks=(), proposal_policies=None,
                  proposal_target_bindings=None, qos_trial_upf=None, qos_upfs=None):
    """No model capability claim can override the system allowlist or UPF scope."""
    checks, actions, seen = [], proposal.get("actions", []), set()
    if type(actions) is not list:
        _check(checks, "action-schema", "fail", "constraint_conflict")
        return checks
    allowed = canonical.get("allowedActions", [])
    canonical_allowed = {row if isinstance(row, str) else row.get("kind") for row in allowed if isinstance(row, (str, dict))}
    source_allowed = context.get("actionCapabilities", {}).get("allowedActions", [])
    context_allowed = {row if isinstance(row, str) else row.get("kind") for row in source_allowed if isinstance(row, (str, dict))}
    policies=None
    if proposal_policies is not None:
        from backend.onprem.domain.intents.proposal_policy import TargetPolicy
        if type(proposal_policies) is not tuple or any(type(p) is not TargetPolicy for p in proposal_policies):
            raise ContractError('invalid_server_proposal_policies')
        policies={(p.action,p.target_id):p for p in proposal_policies}
        from backend.onprem.domain.intents.managed_actions import MANAGED_ACTION_KINDS as MANAGED_KINDS
        if len(policies)!=len(proposal_policies) or any(p.action not in MANAGED_KINDS for p in proposal_policies):
            raise ContractError('invalid_server_proposal_policies')
        canonical_allowed=context_allowed={p.action for p in proposal_policies}
    capabilities = {row.get("actionId"): row for row in capability_checks if type(row) is dict}
    capability_ids=[row.get('actionId') for row in capability_checks if type(row) is dict]
    ambiguous={aid for aid in capability_ids if capability_ids.count(aid)>1}
    if ambiguous:
        capabilities={aid:row for aid,row in capabilities.items() if aid not in ambiguous}
        _check(checks,'action-proof-duplicates','unknown','observation_conflicting')
    nfs = _native_rows(context,(proposal_target_bindings or ()) if policies is not None else None)
    for action in actions:
        if type(action) is not dict:
            _check(checks, "action-schema", "fail", "constraint_conflict")
            continue
        aid, kind, target = action.get("action_id"), action.get("kind"), action.get("target_id")
        nf = nfs.get(target, {})
        policy = policies.get((kind, target)) if policies is not None else None
        # Kinds whose target is not an existing UPF Pod: a new UPF slot, an SBI
        # Deployment or a UE. Their NF type comes from the action/server policy.
        by_kind = {'add_upf': 'UPF', 'assign_sessions': 'UPF', 'reattach_ue': 'UE', 'deploy_gnb': 'GNB',
                   'scale_nf': str((policy.fixed_parameters if policy else {}).get('nf_type', '')).upper() or None}
        if kind in by_kind and policy is not None:
            nf = {'nfType': by_kind[kind]}
        qos_upf = qos_trial_upf or (qos_upfs or {}).get((aid, target))
        if kind == 'update_qos' and qos_upf:
            matches = [n for n in context.get('observedCityState', {}).get('nfInstances', [])
                       if n.get('instanceId') == qos_upf]
            nf = matches[0] if len(matches) == 1 else {}
        prefix = "action:" + str(aid)
        dependencies = action.get("depends_on", [])
        if not aid or aid in seen or type(dependencies) is not list or not set(dependencies) <= seen:
            _check(checks, prefix + ":dag", "fail", "constraint_conflict")
        else:
            _check(checks, prefix + ":dag", "pass")
        seen.add(aid)
        if kind not in UPF_ACTIONS and kind not in by_kind:
            _check(checks, prefix + ":scope", "fail", "scope_unauthorized")
        elif (kind not in canonical_allowed or kind not in context_allowed
              or policies is not None and ((kind,target) not in policies or not nf)):
            _check(checks, prefix + ":scope", "fail", "scope_unauthorized")
        else:
            _check(checks, prefix + ":scope", "pass")
        params = action.get("parameters", {})
        if type(params) is not dict or _forbidden(params):
            _check(checks, prefix + ":immutable-policy", "fail", "constraint_conflict")
        elif (kind == 'assign_sessions' and params.get('mode') in {'migrate','reestablish'} and policy is not None
              and (policy.fixed_parameters or {}).get('mode') == params.get('mode')
              and not params.get('rebuild_sessions') and not params.get('migrate_existing')):
            # Server-granted migration: provider preflight proves the capability.
            _check(checks, prefix + ":continuity", "unknown", "continuity_capability_unverified")
        elif (params.get("rebuild_sessions") or params.get("migrate_existing") or params.get("mode") in ('migrate','reestablish')
              or proposal.get("execution_mode") == "reestablish_sessions"):
            _check(checks, prefix + ":continuity", "fail", "capability_unsupported")
        proof = capabilities.get(aid, {})
        nf_type = nf.get("nfType", nf.get("nf_type", proof.get("nfType")))
        from backend.onprem.domain.intents.managed_actions import scale_rejection
        if kind == 'scale_nf' and policy is not None:
            _check(checks, prefix + ":nf-type", "fail" if scale_rejection(nf_type) else "pass",
                   "scope_unauthorized" if scale_rejection(nf_type) else None)
        elif kind in {'reattach_ue', 'deploy_gnb'} and policy is not None:
            _check(checks, prefix + ":nf-type", "pass")
        elif nf_type is not None and nf_type != "UPF":
            _check(checks, prefix + ":nf-type", "fail", "scope_unauthorized")
        elif nf_type is None:
            _check(checks, prefix + ":nf-type", "unknown", "observation_missing")
        else:
            _check(checks, prefix + ":nf-type", "pass")
        refs = _refs(proof.get("evidenceRefs"))
        state = proof.get("capabilityStatus")
        if state == "unsupported" and refs:
            _check(checks, prefix + ":capability", "fail", "capability_unsupported", refs)
        elif state == "supported" and proof.get("status") == "pass" and refs:
            _check(checks, prefix + ":capability", "pass", refs=refs)
        else:
            _check(checks, prefix + ":capability", "unknown", "capability_unverified", refs)
        preservation = proof.get("preservationStatus")
        if preservation == "unsupported" and refs:
            _check(checks, prefix + ":preservation", "fail", "constraint_conflict", refs)
        elif preservation == "verified" and refs:
            _check(checks, prefix + ":preservation", "pass", refs=refs)
        else:
            _check(checks, prefix + ":preservation", "unknown", "continuity_capability_unverified", refs)
        if not action.get("expected_version"):
            _check(checks, prefix + ":version", "unknown", "version_changed")
    return checks


def _forbidden(value):
    if isinstance(value, dict):
        return any(key in FORBIDDEN_PARAMETERS or _forbidden(item) for key, item in value.items())
    return any(_forbidden(item) for item in value) if isinstance(value, list) else False


def check_non_preemption(proposal, *, capacity_report, protected_services, trusted_actions, demand_ids):
    """Shared-host/site headroom counts positive deltas, never planned reclamation."""
    checks, totals = [], defaultdict(lambda: {"cpuMillicores": 0, "memoryBytes": 0})
    action_proofs = {row.get("actionId"): row for row in trusted_actions}
    if len(action_proofs)!=len(trusted_actions):
        action_proofs={}
        _check(checks,'resource-proof-duplicates','unknown','observation_conflicting')
    needing_resources = [row for row in proposal.get("actions", []) if row.get("kind") in RESOURCE_ACTIONS]
    for action in needing_resources:
        aid = action.get("action_id")
        deltas = action_proofs.get(aid, {}).get("resourceDeltas")
        if type(deltas) is not list or not deltas:
            _check(checks, "resource-delta:" + str(aid), "unknown", "observation_missing")
            continue
        for row in deltas:
            if (type(row) is not dict or not row.get("hostId") or not row.get("siteId")
                    or not all(_number(row.get(key)) for key in ("cpuMillicores", "memoryBytes"))):
                _check(checks, "resource-delta:" + str(aid), "unknown", "observation_conflicting")
                continue
            for scope, ref in (("hosts", row["hostId"]), ("sites", row["siteId"])):
                for key in ("cpuMillicores", "memoryBytes"):
                    totals[(scope, ref)][key] += max(0, row[key])
    report = capacity_report or {}
    report_refs = _refs(report.get("evidenceRefs"))
    if needing_resources and (report.get("status") != "known" or not report_refs):
        _check(checks, "resource-census", "unknown", "observation_missing")
    for (scope, ref), delta in totals.items():
        rows = [row for row in report.get(scope, []) if row.get("hostId" if scope == "hosts" else "siteId") == ref]
        available = rows[0].get("remaining", {}) if len(rows) == 1 else {}
        valid = report.get("status") == "known" and report_refs and all(_number(available.get(key)) for key in delta)
        if not valid:
            _check(checks, "resources:" + scope + ":" + ref, "unknown", "observation_missing")
        elif any(delta[key] > available[key] for key in delta):
            _check(checks, "resources:" + scope + ":" + ref, "fail", "resource_insufficient", report_refs)
        else:
            _check(checks, "resources:" + scope + ":" + ref, "pass", refs=report_refs)
    protected = {row.get("demandId"): row for row in protected_services}
    if len(protected)!=len(protected_services):
        _check(checks,'protected-service-duplicates','unknown','observation_conflicting')
        protected={}
    for demand_id in sorted(demand_ids | set(protected)):
        proof = protected.get(demand_id, {})
        refs = _refs(proof.get("evidenceRefs"))
        if proof.get("status") == "violated" and refs:
            _check(checks, "protected:" + demand_id, "fail", "constraint_conflict", refs)
        elif proof.get("status") == "preserved" and refs:
            _check(checks, "protected:" + demand_id, "pass", refs=refs)
        else:
            _check(checks, "protected:" + demand_id, "unknown", "non_preemption_unverified")
    return checks


def _noop_checks(canonical, context):
    checks = []
    expected = {row.get("demandId") for row in canonical.get("serviceDemands", [])}
    evaluations = context.get("observedCityState", {}).get("serviceEvaluations", [])
    seen = [row.get("demandId") for row in evaluations]
    complete = bool(expected) and len(seen) == len(set(seen)) and set(seen) == expected
    _check(checks, "noop-demand-coverage", "pass" if complete else "unknown", None if complete else "observation_missing")
    for row in evaluations:
        did = str(row.get("demandId"))
        refs = _refs(row.get("evidenceRefs"))
        # Context is system-owned and independently computed; unknown is not hold.
        for field in ("qualityStatus", "continuityStatus"):
            state = row.get(field)
            result = "pass" if state == "satisfied" and refs else "fail" if state == "violated" else "unknown"
            _check(checks, "noop:" + did + ":" + field, result,
                   None if result == "pass" else "constraint_conflict" if result == "fail" else "observation_missing", refs)
    return checks


def predict_service_feasibility(proposal, *, canonical, context, trusted_predictions=(), now,
                                managed_intent=None, managed_intent_guard=None):
    checks = []
    managed=(current_managed_proposal_source(managed_intent,managed_intent_guard,canonical=canonical,context=context)
        if managed_intent is not None else None)
    if not proposal.get("actions"):
        checks = _noop_checks(canonical, context)
        identity = context.get("identityAndVersion", {})
        try:
            fresh = (instant(identity.get('observedAt'))<=instant(now)
                and (managed is not None or instant(now)<instant(identity.get('validUntil'))))
        except (ContractError, ValueError, OverflowError):
            fresh = False
        if not fresh or not context.get("dataQuality", {}).get("identitiesConsistent"):
            _check(checks, "noop-observation-validity", "unknown", "observation_stale_or_conflicting")
        return checks
    measured_after_qos = managed is not None and _multi_qos_measured_after(proposal.get("actions"))
    for demand in canonical.get("serviceDemands", []):
        did = demand.get("demandId")
        profile = demand.get("resolvedQualityProfile") or {}
        targets = profile.get("targets", [])
        if not targets:
            _check(checks, "prediction:" + str(did), "unknown", "target_definition_missing")
        for target in targets:
            tid = target.get("targetId")
            rows = [row for row in trusted_predictions if row.get("demandId") == did and row.get("targetId") == tid]
            proof = rows[0] if len(rows) == 1 else {}
            refs = _refs(proof.get("evidenceRefs"))
            try:
                valid = (proof.get("target") == target and refs
                         and (managed is not None and proof.get('validUntil') is None
                              or instant(now) < instant(proof.get("validUntil")))
                         and bool(proof.get("definitionRef"))
                         and proof.get('definitionRef')==target.get('measurementDefinitionRef'))
            except (ContractError, ValueError, OverflowError):
                valid = False
            state = proof.get("status") if valid else "unknown"
            result = "pass" if state == "supported" else "fail" if state == "violated" else "unknown"
            reason = ("constraint_conflict" if result == "fail" else MEASURED_AFTER_REASON
                      if target.get("metric") in MEASURED_AFTER_METRICS or measured_after_qos
                      else "prediction_evidence_missing_or_outside_domain")
            _check(checks, "prediction:" + str(did) + ":" + str(tid), result, None if result == "pass" else reason, refs)
    if not checks:
        _check(checks, "prediction-targets", "unknown", "target_definition_missing")
    return checks


def assess_proposal(proposal, *, canonical, context, trusted_checks=None, now, proposal_policies=None,
                    proposal_target_bindings=None, managed_intent=None, managed_intent_guard=None):
    """Return bounded candidate verdict, never a claim that the whole city is infeasible."""
    managed=(current_managed_proposal_source(managed_intent,managed_intent_guard,canonical=canonical,context=context)
        if managed_intent is not None else None)
    structural = bind_proposal(proposal, canonical=canonical, context=context, now=now,
        managed_intent=managed_intent,managed_intent_guard=managed_intent_guard)
    trusted = _trusted(proposal, context, trusted_checks, now, managed)
    actions = proposal.get("actions", [])
    if type(actions) is not list:
        actions = []
    trusted = trusted or {}
    evaluation=deepcopy(trusted.get('evaluationEvidence'))
    evaluation_valid=None
    if evaluation is not None:
        try:
            validate_evaluation_evidence(evaluation,now=now,proposal_digest=digest(proposal),
                context_digest=digest(context),canonical=canonical,managed_binding=managed)
            valid=(evaluation['proposalDigest']==digest(proposal) and evaluation['contextDigest']==digest(context)
                and evaluation['canonicalDigest']==digest(canonical)
                and instant(evaluation['evaluatedAt'])<=instant(now)
                and (managed is not None and evaluation['validUntil'] is None
                    or instant(now)<instant(evaluation['validUntil']))
                and evaluation['servicePredictions']==trusted.get('servicePredictions')
                and evaluation['protectedServices']==trusted.get('protectedServices'))
        except (KeyError,TypeError,ValueError,ContractError,OverflowError):valid=False
        evaluation_valid=valid
        if not valid:
            trusted={}
            _check(structural,'service-evaluation-binding','unknown','service_evaluation_binding_changed')
        elif actions and evaluation.get('coverage',{}).get('complete') is not True:
            _check(structural,'protected-service-coverage','unknown','affected_universe_incomplete_or_stale')
    elif actions:
        # Bare historical trusted arrays are not the new producer contract.
        # Native/resource negative checks remain useful, never positive QoS.
        trusted=dict(trusted,servicePredictions=[],protectedServices=[])
        _check(structural,'service-evaluation-binding','unknown','service_evaluation_required')
    action_proofs = trusted.get("actions", [])
    qos_trial = managed is not None and _single_qos_trial(actions)
    sources = evaluation.get('sourceEvaluations', []) if qos_trial and evaluation_valid else []
    source = sources[0] if len(sources) == 1 else {}
    structural.extend(check_actions(proposal, canonical=canonical, context=context,
        capability_checks=action_proofs,proposal_policies=proposal_policies,
        proposal_target_bindings=proposal_target_bindings,
        qos_trial_upf=source.get('qosBounds', {}).get('logicalUpfId'),
        qos_upfs={(s['actionId'], s['targetId']): s['logicalUpfId'] for s in evaluation.get('sourceEvaluations', ())
                  if s.get('logicalUpfId') and s.get('nativeUniverseValidUntil', 0) > instant(now).timestamp()}
                 if managed and evaluation_valid and _multi_qos_measured_after(actions) else None))
    if actions:
        native = trusted.get("nativeValidation", {})
        refs = _refs(native.get("evidenceRefs"))
        status = native.get("status")
        result = "pass" if status == "pass" and refs else "fail" if status == "fail" and refs else "unknown"
        _check(structural, "native-policy-validation", result,
               None if result == "pass" else (native.get("reasonCodes") or ["native_validation_unavailable"])[0], refs)
        structural.extend(check_non_preemption(proposal, capacity_report=trusted.get("capacityReport"),
            protected_services=trusted.get("protectedServices", []), trusted_actions=action_proofs,
            demand_ids={row["demandId"] for row in canonical.get("serviceDemands", [])}))
    elif proposal.get("decision_kind") != "no-op" or not isinstance(proposal.get("decision_reason"), str) or not proposal["decision_reason"].strip():
        _check(structural, "explicit-noop", "fail", "constraint_conflict")
    if qos_trial:
        supported = (source.get('actionId') == actions[0].get('action_id')
                     and source.get('targetId') == actions[0].get('target_id')
                     and source.get('status') == 'trial_supported'
                     and source.get('nativeUniverseValidUntil', 0) > instant(now).timestamp())
        prediction = []
        _check(structural, 'qos-trial', 'pass' if supported else 'unknown',
               None if supported else (source.get('reasonCodes') or ['qos_trial_evidence_missing'])[0],
               source.get('evidenceRefs', []))
    else:
        prediction = predict_service_feasibility(proposal, canonical=canonical, context=context,
            trusted_predictions=trusted.get("servicePredictions", []), now=now,
            managed_intent=managed_intent,managed_intent_guard=managed_intent_guard)
    resolved_objections = []
    finding_checks = trusted.get("findingChecks", [])
    discussion = context.get("discussion", {})
    unresolved = discussion.get("unresolvedObjections", [])
    proposal_ref = discussion.get("proposalRef") or proposal.get("plan_id")
    foreign_findings = set()
    relevant_findings = set()
    for objection in unresolved:
        if type(objection) is not dict:
            continue
        ids = {objection.get("objectionId"), objection.get("findingId")} - {None}
        if objection.get("proposalRef") and proposal_ref and objection["proposalRef"] != proposal_ref:
            foreign_findings.update(ids)
        else:
            relevant_findings.update(ids)
    referenced = set()
    for objection in unresolved:
        if type(objection) is str:
            oid, fid = objection, objection
        else:
            # Empty references are global. A rejected candidate's objection
            # must not contaminate another candidate's independent verdict.
            if objection.get("proposalRef") and proposal_ref and objection["proposalRef"] != proposal_ref:
                continue
            oid, fid = objection.get("objectionId"), objection.get("findingId")
        rows = [row for row in finding_checks
                if row.get("findingId") in {oid, fid}
                and (not row.get("proposalRef") or row.get("proposalRef") == proposal_ref)]
        proof = rows[0] if len(rows) == 1 else {}
        refs = _refs(proof.get("evidenceRefs"))
        status = proof.get("status")
        result = "pass" if status == "resolved" and refs else "fail" if status == "contradiction" and refs else "unknown"
        if result == "pass":
            resolved_objections.append(oid)
        referenced.update(id(row) for row in rows)
        _check(structural, "objection:" + str(oid), result,
               None if result == "pass" else "constraint_conflict" if result == "fail" else "unresolved_objection", refs)
    for row in finding_checks:
        if (id(row) in referenced
                or row.get("findingId") in foreign_findings - relevant_findings
                or row.get("proposalRef") and proposal_ref and row["proposalRef"] != proposal_ref):
            continue
        status = row.get("status")
        refs = _refs(row.get("evidenceRefs"))
        result = "pass" if status == "resolved" and refs else "fail" if status == "contradiction" and refs else "unknown"
        _check(structural, "finding:" + str(row.get("findingId")), result,
               None if result == "pass" else "constraint_conflict" if result == "fail" else "unresolved_objection", refs)
    for source in trusted.get("knowledgeSources", []):
        try:
            usable = validate_knowledge_source(source, now=now)["usable"]
        except (ContractError, ValueError, OverflowError):
            usable = False
        _check(structural, "citation:" + str(source.get("sourceRef")), "pass" if usable else "unknown",
               None if usable else "knowledge_source_unavailable_or_revoked")
    structure, predicted = _state(structural), _state(prediction)
    overall = "infeasible" if "infeasible" in (structure, predicted) else "feasible" if structure == predicted == "feasible" else "unknown"
    if qos_trial:
        overall = structure
    all_checks = structural + prediction
    reasons = sorted({reason for row in all_checks for reason in row["reasonCodes"]})
    refs = sorted({ref for row in all_checks for ref in row["evidenceRefs"]})
    recommendation = []
    if overall == "infeasible":
        recommendation = [{"reasonCodes": reasons, "description": "No verified safe alternative is established for this candidate; retain original requirements and evaluate another authorized candidate or obtain a new approved revision.",
                           "requiresApproval": False, "changedConstraints": [], "safeAlternativeKnown": False}]
    return {"schemaVersion": "cityverse.guard-verdict/v1", "verdictId": "guard-" + digest({"proposal": proposal, "context": digest(context), "now": instant(now).isoformat()}),
        "proposalId": proposal.get("plan_id"), "proposalDigest": digest(proposal),
        "checkedBindings": deepcopy(context.get("identityAndVersion", {})), "contextDigest": digest(context),
        "evaluatedAt": instant(now).isoformat(), "validUntil": context.get("identityAndVersion", {}).get("validUntil"),
        "structuralResourceFeasibility": structure, "predictedServiceFeasibility": predicted,
        "observedFulfilment": "not_measured", "feasibility": overall,
        "judgementScope": "candidate-only", "cityFeasibility": "not_established", "authorization": "deny-mutation",
        "executionAllowed": False, "executionAuthorizationRef": None, "reservationRefs": [], "fenceRefs": [],
        "reasonCodes": reasons, "recommendations": recommendation, "checks": all_checks, "evidenceRefs": refs,
        "evaluationEvidence": evaluation, "evaluationEvidenceDigest": digest(evaluation) if evaluation is not None else None,
        "evaluationEvidenceValid": evaluation_valid,
        "resolvedObjectionIds": sorted(set(resolved_objections)), "attentionRequired": overall != "feasible"}
