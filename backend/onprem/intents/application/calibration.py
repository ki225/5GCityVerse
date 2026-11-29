"""calibration responsibilities."""
from backend.onprem.core.time_codec import EVIDENCE_WINDOW, NO_SKEW_WINDOW, OPEN_UPPER_WINDOW, age_fresh
from dataclasses import asdict
from copy import deepcopy
import json, time
from pathlib import Path
from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.core.errors import ContractError
from backend.onprem.domain.intents.managed_actions import action_operation_key
from backend.onprem.domain.intents.contracts import spaced_json_digest as digest
from backend.onprem.domain.intents.planning_window import PlanningError
from backend.onprem.storage.journals.calibration import load_capacity_receipt
from backend.onprem.domain.capacity.path_calibration import (
    resource_class,
    scheduling_class,
    _validate_resource_sample,
)
from backend.onprem.intents.observations.nf_load import NativeNfResourceReader
from backend.onprem.storage.journals.calibration import PathCalibration
from backend.onprem.domain.capacity.path_calibration import (
    hardware_identity,
    nf_fingerprint,
    calibration_cohort,
)
from backend.onprem.domain.intents.proposal_policy import ResourceBudget, TargetPolicy
from backend.onprem.domain.capacity.configuration import CapacityProfile
from backend.onprem.domain.capacity.configuration import ACTION_PROVIDERS
from backend.onprem.domain.capacity.configuration import CALIBRATED_ACTIONS
from backend.onprem.domain.capacity.configuration import image_digest

class NativeCalibrationSourceGuard:
    def __init__(self,load_reader,hardware_reader,native_api,upf_api,policies,profiles,*,clock=time.time):
        self.load_reader,self.hardware_reader,self.native_api,self.upf_api=load_reader,hardware_reader,native_api,upf_api
        self.policies={(p.action,p.target_id):p for p in policies};self.profiles={p.profile_id:p for p in profiles};self.clock=clock
        self.resource_reader=NativeNfResourceReader(load_reader,clock=clock)

    def _active_universe(self, snapshot):
        """Independent SMF census for plans whose service effect is measured after dispatch."""
        from backend.onprem.domain.evidence.observations import digest
        try:
            census = self.native_api.active_inventory()
            refs = sorted(digest(row['session_key']) for row in census['sessions'])
            now = self.clock()
            if (census.get('complete') is True and census.get('source') == 'native-smf-active-sessions'
                    and age_fresh(now - census['observed_at'], OPEN_UPPER_WINDOW)
                    and 0 <= now - snapshot.observed_at < snapshot.maximum_age_seconds
                    and refs == sorted(digest(s.key.token) for s in snapshot.sessions)):
                return dict(nativeSessionRefs=refs, nativeUniverseRef='native-census-sha256:' + digest(census),
                            nativeUniverseValidUntil=min(EVIDENCE_WINDOW.valid_until(census['observed_at']),
                                                        snapshot.observed_at + snapshot.maximum_age_seconds))
        except (AttributeError, OSError, KeyError, TypeError, ValueError, ActuationBlocked):
            pass
        return {}

    def service_effect_sources(self, candidate, snapshot):
        """Read-only, exact empirical domains; never provider preflight/admission.

        The normal configured guard supplies all native readers. No model or
        discussion-provided proof port can replace this production source.
        Unsupported actions and missing full-cohort offered measurements remain
        explicit unknowns. A QoS trial uses exact session and receiver evidence.
        Resize also requires a commissioned NF measurement source.
        """
        from backend.onprem.domain.intents.action_contracts import ActionRequest
        from backend.onprem.domain.evidence.observations import digest as content_digest
        from backend.onprem.intents.planning.feasibility import _multi_qos_measured_after
        if _multi_qos_measured_after(list(candidate.to_dict()['actions'])):
            # Measuring effect later still needs a current, complete affected population.
            sessions = {s.key.token: s.upf_id for s in snapshot.sessions}
            aliases = snapshot.spatial_context.get('nativeSessionTargetIds', {})
            universe = self._active_universe(snapshot)
            output = []
            for action in candidate.actions:
                row = dict(actionId=action.action_id, targetId=action.target_id, status='unknown',
                           reasonCodes=['service_effect_calibration_unavailable'], evidenceRefs=[])
                if universe and action.session_keys and all(sessions.get(k) == action.target_id for k in action.session_keys):
                    row.update(logicalUpfId=aliases.get(action.target_id, action.target_id), **universe)
                output.append(row)
            return output
        from backend.onprem.domain.intents.managed_actions import TOPOLOGY_ACTION_KINDS
        topology_universe = (self._active_universe(snapshot)
                             if any(a.kind in TOPOLOGY_ACTION_KINDS for a in candidate.actions) else {})
        output = []
        for action in candidate.actions:
            row = dict(actionId=action.action_id, targetId=action.target_id,
                status='unknown', reasonCodes=['service_effect_domain_unsupported'], evidenceRefs=[])
            if action.kind in TOPOLOGY_ACTION_KINDS:
                row.update(topology_universe)
            output.append(row)
            if len(candidate.actions) == 1 and action.kind == 'update_qos':
                self._qos_effect_source(action, snapshot, row)
                continue
            if len(candidate.actions) != 1 or action.kind != 'resize_nf':
                continue
            # A resize with probe-only objectives can measure its effect after execution.
            # Scope still needs an independent census; resource calibration is checked at admission.
            row.update(self._active_universe(snapshot))
            if self.load_reader is None or self.hardware_reader is None:
                continue
            if set(action.parameters)-{'container','resources'} or action.session_keys:
                continue
            if dict(snapshot.target_versions).get(action.target_id)!=action.expected_version:
                row['reasonCodes']=['service_effect_target_version_changed']
                continue
            try:
                policy=self.policies[(action.kind,action.target_id)]
                profile=self.profiles[policy.calibration_profile_id]
                scheme,sha,path=profile.calibration_evidence.split(':',2)
                if scheme!='sha256':raise ValueError('pinned_receipt_required')
                receipt=load_capacity_receipt(Path(path),sha,now=self.clock())
                request=ActionRequest(action.kind,action.target_id,candidate.intent_id,
                    action_operation_key(candidate.plan_id, action.action_id),action.expected_version,
                    dict(action.parameters),action.session_keys)
                # _check independently rechecks current source hardware, image,
                # UID/epoch, complete native census and requested resource class.
                current=self._check(policy,profile,request,{'uid':receipt['native_pod_uid']})
                original_version=current.pop('_sourcePodVersion',None)
                original_identity=current.pop('_sourcePodIdentity',None)
                closing_pod,closing_identity=self.load_reader._pod(
                    self.load_reader.targets[receipt['measured_target_id']])
                if (not original_version or original_version!=action.expected_version
                    or closing_pod.get('metadata',{}).get('resourceVersion')!=original_version
                    or closing_identity!=original_identity
                    or not 0<=self.clock()-snapshot.observed_at<=snapshot.maximum_age_seconds):
                    raise ActuationBlocked('Current source native version/spec changed')
                row.update(nativeSessionRefs=sorted(content_digest(r['session_key']) for r in current['sessions']),
                    nativeUniverseRef='native-census-sha256:'+content_digest(current),
                    nativeUniverseValidUntil=min(EVIDENCE_WINDOW.valid_until(current['observed_at']),
                        snapshot.observed_at+snapshot.maximum_age_seconds))
                effect=receipt['service_effect_calibration']
                metrics=snapshot.fresh_metrics(self.clock())
                cohorts=dict(snapshot.native_target_session_keys)
                cohort_target = effect['targetId']
                if cohort_target not in cohorts:
                    identities = snapshot.spatial_context.get('nativeTargetBindings', {}).get('targets', {})
                    target = identities.get(cohort_target, {})
                    if (target.get('pod') == action.target_id
                            and target.get('podUid') == receipt['native_pod_uid']
                            and target.get('container') == action.parameters.get('container')
                            and target.get('resourceVersion') == original_version):
                        cohort_target = target.get('logicalNfId')
                declared=effect.get('direction_domain')
                if effect.get('schemaVersion')=='cityverse.receiver-effect-calibration/v2':
                    from backend.onprem.domain.capacity.path_calibration import direction_domain
                    declared=direction_domain(declared)
                    actual=[m for m in metrics if m.name in {'ul_offered_bps','dl_offered_bps'}
                        and m.source=='native-iperf3-sender' and m.unit=='bps'
                        and m.scope=='per_session' and m.statistic=='mean']
                    pairs={(m.resource_id,m.name[:2]) for m in actual}
                    expected={(key,d) for key,dirs in declared.items() for d in dirs}
                    declaration=snapshot.spatial_context.get('workloadDeclaration',{}).get('directions')
                    if (pairs!=expected or len(actual)!=len(expected)
                            or declaration is None or direction_domain(declaration)!=declared):
                        row['reasonCodes']=['current_direction_domain_changed']
                        continue
                trials=[]
                for trial in effect['trials']:
                    rates=trial['loadShape']['all_rates_kbps']
                    if declared is not None and trial['loadShape'].get('directions_by_session')!=declared:
                        continue
                    bindings=trial['cohort']
                    if (calibration_cohort(current,bindings)!=calibration_cohort(trial['nativeCensus'],bindings)
                            or set(rates)!={s.key.token for s in snapshot.sessions}
                            or set(trial['loadShape']['session_keys'])!=set(cohorts.get(cohort_target,()))):
                        continue
                    exact=True;windows=[]
                    for key,directions in rates.items():
                        for direction,rate in directions.items():
                            readings=[m for m in metrics if m.resource_id==key
                                and m.name==direction+'_offered_bps' and m.unit=='bps'
                                and m.scope=='per_session' and m.statistic=='mean'
                                and m.source=='native-iperf3-sender']
                            if len(readings)!=1 or readings[0].value!=rate*1000:
                                exact=False
                            else:windows.append((readings[0].observed_at-readings[0].window_seconds,readings[0].observed_at))
                    if not windows or min(w[1] for w in windows)-max(w[0] for w in windows)<5:
                        exact=False
                    if exact:trials.append(trial)
                if not trials:
                    row['reasonCodes']=['current_full_cohort_or_load_shape_unproven']
                    continue
                if load_capacity_receipt(Path(path),sha,now=self.clock())!=receipt:
                    raise ContractError('service_effect_artifact_changed_during_read')
                row.update(status='verified',reasonCodes=[],evidenceRefs=['sha256:'+sha],
                    verifiedDomain=dict(hardwareId=profile.hardware_id,softwareVersion=profile.software_version,
                        trafficProfile=profile.traffic_profile,nativePodUid=receipt['native_pod_uid'],
                        targetId=effect['targetId'],logicalTargetId=cohort_target,
                        resourceClass=deepcopy(effect['resourceClass']),
                        nativeEpochs=sorted(u['upf_epoch'] for u in current['upfs'])),
                    calibrationDomain=deepcopy(effect),trials=trials,
                    validUntil=min(profile.valid_until,snapshot.observed_at+snapshot.maximum_age_seconds,
                        *[t['validUntil'] for t in trials]))
            except (OSError,KeyError,IndexError,TypeError,ValueError,ContractError,ActuationBlocked):
                row['reasonCodes']=['service_effect_source_missing_stale_or_drifted']
        return output

    def _qos_effect_source(self, action, snapshot, row):
        """Record native policing bounds separately from achieved receiver rates."""
        from backend.onprem.domain.evidence.measurements import GroupQerBlocked, _ambr_qer
        from backend.onprem.domain.intents.managed_actions import action_target_version
        from backend.onprem.runtime.resources.providers import SessionQerProvider

        if len(action.session_keys) != 1:
            row['reasonCodes'] = ['single_session_qos_evidence_required']
            return
        key = action.session_keys[0]
        try:
            if (action_target_version(snapshot, action.kind, action.target_id) != action.expected_version
                    or key not in {s.key.token for s in snapshot.sessions}):
                raise ValueError()
            inventory = SessionQerProvider(self.native_api, clock=self.clock).current_policy((key,))
            now = self.clock()
            if (inventory['session_versions'][key] != dict(snapshot.target_versions).get(key)
                    or not age_fresh(now - inventory['observed_at'], NO_SKEW_WINDOW)
                    or not 0 <= now - snapshot.observed_at < snapshot.maximum_age_seconds):
                raise ValueError()
            native = inventory['sessions'][key]
            current = _ambr_qer(native['qers'])['mbrKbps']
            ceiling = native['authorizedRatesKbps']
            proposed = (action.parameters['rates_by_session'][key] if 'rates_by_session' in action.parameters
                        else action.parameters['rates_kbps'])
            if (not isinstance(native['sessionRuleId'], str) or not native['sessionRuleId']
                    or set(ceiling) != {'ul', 'dl'} or set(proposed) != {'ul', 'dl'}
                    or any(type(ceiling[d]) is not int or ceiling[d] <= 0
                           or type(proposed[d]) is not int or proposed[d] <= 0 for d in ceiling)):
                raise ValueError()
            bounds = dict(sessionRef=digest(key), sessionVersion=inventory['session_versions'][key],
                          sessionRuleId=native['sessionRuleId'], authorizedRatesKbps=ceiling,
                          currentRatesKbps=current, proposedRatesKbps=proposed,
                          observedAt=inventory['observed_at'])
            reason = 'qos_baseline_does_not_support_trial'
            if any(current[d] > ceiling[d] for d in ceiling):
                reason = 'current_qer_exceeds_session_authorization'
            elif any(proposed[d] > ceiling[d] for d in ceiling):
                reason = 'proposed_qer_exceeds_session_authorization'
            elif all(proposed[d] >= current[d] for d in current):
                baseline = {}
                metrics = snapshot.fresh_metrics(now)
                for d in current:
                    if proposed[d] == current[d]:
                        continue
                    pair = []
                    for suffix, origin in (('offered', 'sender'), ('received', 'receiver')):
                        readings = [m for m in metrics if m.resource_id == key and m.name == f'{d}_{suffix}_bps'
                                    and m.source == 'native-iperf3-' + origin and m.unit == 'bps'
                                    and m.scope == 'per_session' and m.statistic == 'mean']
                        if len(readings) == 1:
                            pair.append(readings[0])
                    if len(pair) != 2:
                        break
                    sent, received = pair
                    start = max(m.observed_at - m.window_seconds for m in pair)
                    end = min(m.observed_at for m in pair)
                    cap = current[d] * 1000
                    if (end <= start or not 0.9 * cap <= received.value <= 1.1 * cap
                            or sent.value <= max(cap, received.value)):
                        break
                    baseline[d] = dict(offeredBps=sent.value, receivedBps=received.value,
                                       windowStart=start, windowEnd=end)
                else:
                    if baseline:
                        from backend.onprem.domain.evidence.observations import digest as content_digest
                        census = self.native_api.active_inventory()
                        refs = [content_digest(s['session_key']) for s in census['sessions']]
                        if (census.get('complete') is not True or census.get('source') != 'native-smf-active-sessions'
                                or not age_fresh(self.clock() - census['observed_at'], NO_SKEW_WINDOW)
                                or sorted(refs) != sorted(content_digest(s.key.token) for s in snapshot.sessions)):
                            raise ValueError()
                        bounds['baseline'] = baseline
                        session_target = next(s.upf_id for s in snapshot.sessions if s.key.token == key)
                        aliases=snapshot.spatial_context.get('nativeSessionTargetIds',{})
                        bounds['logicalUpfId'] = aliases.get(session_target,session_target)
                        row.update(status='trial_supported', nativeSessionRefs=sorted(refs),
                                   nativeUniverseRef='native-census-sha256:' + content_digest(census),
                                   nativeUniverseValidUntil=min(EVIDENCE_WINDOW.valid_until(census['observed_at']), EVIDENCE_WINDOW.valid_until(inventory['observed_at']),
                                       snapshot.observed_at + snapshot.maximum_age_seconds,
                                       min(b['windowEnd'] for b in baseline.values()) + snapshot.maximum_age_seconds))
                        reason = None
            row.update(qosBounds=deepcopy(bounds), reasonCodes=[reason] if reason else [],
                       evidenceRefs=['session-qer-sha256:' + digest(bounds)])
        except (KeyError, TypeError, ValueError, ContractError, ActuationBlocked, GroupQerBlocked):
            row['reasonCodes'] = ['qos_authorization_or_native_version_unproven']

    def validate_snapshot(self,policy,profile,action,snapshot,membership):
        source=policy.measurement_source_target_id
        if (source==action.target_id or source not in self.load_reader.targets
                or profile is None or not 0<=self.clock()-snapshot.observed_at<=snapshot.maximum_age_seconds):
            raise PlanningError('native_calibration_source_unknown_or_stale')
        cohort=dict(snapshot.native_target_session_keys).get(source,())
        members=[s for s in snapshot.sessions if s.upf_id==source]
        if not members or set(cohort)!={s.key.token for s in members} or len({s.slice_instance_id for s in members})!=1:
            raise PlanningError('native_calibration_source_cohort_incomplete')
        if not set(cohort).intersection(m.session_token for m in membership.members):
            raise PlanningError('native_calibration_source_outside_intent_membership')
        if set(dict(snapshot.target_measurement_ids).get(source,()))!=set(policy.measurement_resource_ids):
            raise PlanningError('native_calibration_source_measurements_missing')
        try:
            parts=profile.calibration_evidence.split(':',2)
            result=load_capacity_receipt(Path(parts[2]),parts[1],now=self.clock())
            record=json.loads(Path(parts[2]).read_bytes())
            original,_=PathCalibration(**record['trials'][0]['path_profile']).load(self.clock())
            if (parts[0]!='sha256' or result['measured_target_id']!=source or result['capacity_profile']!=asdict(profile)
                    or result['calibration_resource_class']!=policy.calibration_resource_class
                    or set(original['load_shape']['session_keys'])!=set(cohort)):
                raise ValueError()
        except (IndexError,KeyError,TypeError,ValueError,ContractError):
            raise PlanningError('native_calibration_source_receipt_or_cohort_changed') from None

    def check_request(self,request,before):
        policy=self.policies.get((request.action,request.target_id))
        if policy is None or not (policy.measurement_source_target_id or policy.calibration_resource_class):return
        try:self._check(policy,self.profiles[policy.calibration_profile_id],request,before)
        except (OSError,KeyError,TypeError,ValueError,ContractError):
            raise ActuationBlocked('Current calibrated source/destination evidence required') from None

    def _check(self,policy,profile,request,before):
        resize=request.action=='resize_nf'
        parts=profile.calibration_evidence.split(':',2)
        if len(parts)!=3 or parts[0]!='sha256':raise ActuationBlocked('Pinned NF capacity receipt required')
        result=load_capacity_receipt(Path(parts[2]),parts[1],now=self.clock())
        source=policy.measurement_source_target_id or (result['measured_target_id'] if resize else '')
        if source not in self.load_reader.targets or (not resize and before.get('exists') is not False):
            raise ActuationBlocked('Current existing source and absent deployment target required')
        if resize and (self.load_reader.targets[source].get('pod')!=request.target_id
                or self.load_reader.targets[source].get('container')!=request.parameters.get('container')):
            raise ActuationBlocked('Resize target/container differs from trusted measured source')
        if (result['capacity_profile']!=asdict(profile) or result['measured_target_id']!=source
                or result['calibration_resource_class']!=policy.calibration_resource_class):
            raise ActuationBlocked('Calibrated NF source changed')
        record=json.loads(Path(parts[2]).read_bytes())
        original,_=PathCalibration(**record['trials'][0]['path_profile']).load(self.clock())
        if resize and resource_class(request.parameters.get('resources'))!=result['calibration_resource_class']['resource_class']:
            raise ActuationBlocked('Requested allocation was not measured')
        census=self.native_api.active_inventory();calibration_cohort(census,original['all_job_bindings'])
        with self.load_reader.lock:
            prior=self.load_reader.previous.get(source)
        from concurrent.futures import ThreadPoolExecutor
        from contextvars import copy_context
        with ThreadPoolExecutor(max_workers=3) as workers:
            load = workers.submit(copy_context().run, self.load_reader.sample, source)
            cgroup = workers.submit(copy_context().run, self.resource_reader.sample, source)
            hardware_read = workers.submit(copy_context().run, self.hardware_reader, source)
            sample = load.result()
            actual_resources = cgroup.result()
            hardware_proof = hardware_read.result()
        if (resize and prior is not None and nf_fingerprint(prior) == nf_fingerprint(sample)
                and sample['observed_at'] - prior['observed_at'] > 30
                and all(sample['interfaces'][role]['rx_bytes'] >= prior['interfaces'][role]['rx_bytes']
                        for role in ('n3', 'n6'))):
            # Admission can outlive the previous counter pair. Read a fresh
            # local pair under the same deadline, without changing its bounds.
            from backend.onprem.runtime.scenarios.engine import ExecutionDeadlineExceeded, remaining_timeout
            prior = sample
            pause = max(0, .1 - (self.clock() - prior['observed_at']))
            if pause:
                if remaining_timeout(pause) < pause:
                    raise ExecutionDeadlineExceeded()
                time.sleep(pause)
            sample = self.load_reader.sample(source)
        pod,identity=self.load_reader._pod(self.load_reader.targets[source])
        _validate_resource_sample(actual_resources)
        if (actual_resources['identity']!=identity or not age_fresh(self.clock()-actual_resources['observed_at'], NO_SKEW_WINDOW)
                or not resize and scheduling_class(actual_resources)!=result['calibration_resource_class']):
            raise ActuationBlocked('Current cgroup reservation/limits differ from native calibrated allocation')
        hardware=hardware_identity(hardware_proof)
        hw={k:v for k,v in hardware.items() if k not in {'target_id','pod_uid'}}
        if (sample['pod_uid']!=result['native_pod_uid'] or hardware['pod_uid']!=sample['pod_uid']
                or identity['pod_uid']!=sample['pod_uid'] or digest(hw)!=profile.hardware_id
                or any(identity.get(k)!=sample.get(k) for k in ('container_id','restart_count','resources','image','image_id'))
                or (nf_fingerprint(dict(sample,resources=None))!=nf_fingerprint(dict(original['nf_samples'][0],resources=None)) if resize
                    else nf_fingerprint(sample)!=original['nf_fingerprint'])
                or resize and before.get('uid')!=sample['pod_uid']
                or not age_fresh(self.clock()-sample['observed_at'], NO_SKEW_WINDOW)
                or not age_fresh(self.clock()-hardware_proof['observed_at'], NO_SKEW_WINDOW)
                or not age_fresh(self.clock()-census['observed_at'], NO_SKEW_WINDOW)):
            raise ActuationBlocked('Source native incarnation/configuration/hardware changed')
        if prior is None or nf_fingerprint(prior)!=nf_fingerprint(sample):
            raise ActuationBlocked('Current bracketing source load required')
        window=sample['observed_at']-prior['observed_at']
        deltas=[sample['interfaces'][role]['rx_bytes']-prior['interfaces'][role]['rx_bytes'] for role in ('n3','n6')]
        if not .1<=window<=30 or any(d<0 for d in deltas):raise ActuationBlocked('Current source load window invalid')
        load=sum(deltas)*8/window
        scope=dict(policy.calibration_scope);scope['load_bps']=load
        if not profile.supports(**scope,now=self.clock()):raise ActuationBlocked('Current source load outside measured envelope')
        if resize:
            closing=self.native_api.active_inventory();calibration_cohort(closing,original['all_job_bindings'])
            if (census.get('smf_boot_epoch')!=closing.get('smf_boot_epoch')
                    or not age_fresh(self.clock()-closing['observed_at'], NO_SKEW_WINDOW)):
                raise ActuationBlocked('Source SMF epoch changed during preflight')
            return dict(closing,_sourcePodVersion=pod.get('metadata',{}).get('resourceVersion'),
                _sourcePodIdentity=deepcopy(identity))
        destination=self.upf_api.calibration_placement(request.target_id)
        nodes=[n for n in destination['nodes'] if n.get('node_id')==request.parameters.get('node_id')]
        if (destination.get('schema')!='cityverse.nf-placement-calibration/v1'
                or destination['target_id']!=request.target_id
                or destination['template_id']!=request.parameters.get('template_id')
                or destination['slice']!=pod['metadata'].get('labels',{}).get('cityverse.io/slice')
                or destination['image_digest']!=image_digest(profile.software_version)
                or (destination['cpu_cores'],destination['memory_bytes'])!=(profile.cpu_cores,profile.memory_bytes)
                or destination.get('resource_class')!=result['calibration_resource_class']['resource_class']
                or len(nodes)!=1 or nodes[0]['hardware_id']!=profile.hardware_id or nodes[0].get('capacity_verified') is not True
                or not age_fresh(self.clock()-destination['observed_at'], NO_SKEW_WINDOW)):
            raise ActuationBlocked('Destination template/slice/hardware/resources do not match calibration')
        closing=self.native_api.active_inventory();calibration_cohort(closing,original['all_job_bindings'])
        if (census.get('smf_boot_epoch')!=closing.get('smf_boot_epoch')
                or not age_fresh(self.clock()-closing['observed_at'], NO_SKEW_WINDOW)):
            raise ActuationBlocked('Source SMF epoch changed during preflight')


def bind_calibration(manifest,inventory,receipt,sha256,*,targets,now=None):
    """Operator-only: annotate existing same-slice grants with verified evidence."""
    from copy import deepcopy
    result=load_capacity_receipt(receipt,sha256,now=now)
    source=result['measured_target_id'];rows=inventory['resources']
    sources=[r for r in rows if r['target_id']==source and r['provider']=='qos' and r.get('commissioned') is True]
    if (len(sources)!=1 or sources[0].get('pod_uid')!=result['native_pod_uid']
            or not targets or len(set(targets))!=len(targets)):
        raise ContractError('exact_commissioned_source_and_targets_required')
    output=deepcopy(manifest);matched=set()
    for grant in output['grants']:
        policy=grant['policy'];target=policy['target_id']
        if target not in targets or policy['action'] not in {'add_upf','place_nf','resize_nf'}:continue
        if policy['action']=='resize_nf':
            destinations=[r for r in rows if r['target_id']==target and r['provider']=='kubernetes' and r.get('commissioned') is True]
            if len(destinations)!=1 or destinations[0].get('pod_uid')!=result['native_pod_uid']:
                raise ContractError('resize_calibration_exact_native_pod_required')
            policy.update(result['target_policy_calibration']);matched.add(target)
            continue
        destinations=[r for r in rows if r['target_id']==target and r['provider']=='upf' and r.get('commissioned') is True]
        if len(destinations)!=1 or destinations[0].get('slice')!=sources[0].get('slice') or not sources[0].get('slice'):
            raise ContractError('calibration_source_destination_slice_mismatch')
        policy.update(result['target_policy_calibration'],measurement_source_target_id=source);matched.add(target)
    if matched!=set(targets):raise ContractError('calibration_cannot_add_ungranted_target')
    profiles=output.setdefault('capacity_profiles',[])
    if any(p['profile_id']==result['capacity_profile']['profile_id'] for p in profiles):raise ContractError('duplicate_calibration_profile')
    profiles.append(result['capacity_profile'])
    return output


def resource_action_readiness(config, capabilities, *, now=None):
    """Join real registry capabilities with configured targets and budgets.

    Never calls a provider or changes native state. A configured capability and
    authorization are only prerequisites; this does not approve any ResourcePlan.
    """
    capability_rows = {row['action']: row for row in capabilities}
    targets = tuple(TargetPolicy(**row) for row in config.get('targets', ()))
    budgets = {key: ResourceBudget(**row) for key, row in config.get('budgets', {}).items()}
    now = time.time() if now is None else now
    profiles = {}
    for raw in config.get('capacity_profiles', ()):
        try:
            profile = CapacityProfile(**raw)
            if profile.valid_until > now:
                profiles[profile.profile_id] = profile
        except (ContractError, ValueError, TypeError):
            continue
    rows = []
    for action, provider in ACTION_PROVIDERS.items():
        cap = capability_rows.get(action, {})
        action_targets = [row for row in targets if row.action == action]
        action_budgets = [key for key, row in budgets.items() if action in row.allowed_actions]
        missing = ['current_native_preflight_and_ownership_required']
        def commissioned(row):
            profile = profiles.get(row.calibration_profile_id)
            scope = row.calibration_scope
            return (profile is not None and bool(scope) and all(scope.get(key) == getattr(profile, key)
                for key in ('nf_type', 'hardware_id', 'software_version', 'traffic_profile', 'cpu_cores', 'memory_bytes'))
                and bool(row.measurement_resource_ids)
                and (row.load_metric_name, row.load_metric_source, row.load_metric_scope) ==
                    (profile.load_metric_name, profile.load_metric_source, profile.load_metric_scope))
        capacity_ready = action not in CALIBRATED_ACTIONS or bool(action_targets) and all(commissioned(row) for row in action_targets)
        if not capacity_ready:
            missing.append('native_capacity_calibration_required')
        if any(row.measurement_source_target_id for row in action_targets):
            missing.append('current_calibrated_source_and_destination_required')
        if action == 'update_qos':
            missing.append('current_native_qer_path_capacity_and_cohort_required')
        if not action_targets:
            missing.append('authorized_target_required')
        if not action_budgets:
            missing.append('resource_budget_required')
        if cap.get('status') != 'configured':
            missing.append('native_capability_not_configured')
        rows.append({'action': action, 'provider': provider,
            'provider_configured': bool(config.get('providers', {}).get(provider)),
            'native_capability_status': cap.get('status', 'not_observed'),
            'authorized_targets': [row.target_id for row in action_targets],
            'budget_ids': action_budgets,
            'authority_configured': bool(action_targets) and bool(action_budgets),
            'capacity_commissioned': capacity_ready if action in CALIBRATED_ACTIONS else None,
            'configured_authorized': cap.get('status') == 'configured' and bool(action_targets) and bool(action_budgets) and capacity_ready,
            'execution_requirements': missing, 'native_execution_verified': False})
    return {'schema': 'cityverse.resource-action-readiness/v1', 'actions': rows}

