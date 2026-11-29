"""service routes responsibilities."""

from backend.onprem.domain.intents.contracts import compact_json_digest
import json
import hashlib
import asyncio
from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.domain.intents.action_contracts import Capability, _json
from backend.onprem.domain.evidence.sessions import session_rows


class ApplicationEndpointProvider:
    actions = ('bind_application_endpoint', 'drain_application_endpoint')
    def __init__(self, registry):
        self.registry = registry
    def capabilities(self):
        ready = callable(self.registry.native_reader) and callable(self.registry.session_reader)
        # Base route provisioning also serves first-flow/commissioning DAGs.
        # Existing scenario traffic readiness belongs to its trusted scope.
        return tuple(Capability(a, 'configured' if ready else 'not_configured') for a in self.actions)
    def recovery_authorized(self, request):
        transition = getattr(self.registry, 'scenario_transition_adapter', None)
        return transition is not None and transition.recovery_authorized(request)
    def inspect(self, request):
        value = self.registry.read(request.target_id)
        result={'source': 'server-service-route-registry/v1', 'version': value['version'] if value else 'absent', 'binding': value}
        if value and value['accepting']:
            result['native_path']=self.registry.for_session({'roundId':value['round_id'],'generation':value['generation']},
                {'sessionKey':value['session_key']})
        transition = getattr(self.registry, 'scenario_transition_adapter', None)
        if transition is not None:
            proof = transition.readback(request)
            if proof is not None:
                result['scenario_transition'] = proof
        return result
    def preflight(self, request, before):
        transition = getattr(self.registry, 'scenario_transition_adapter', None)
        if (request.action == 'bind_application_endpoint' and transition is not None
                and transition.authorized(request) and not transition.available()):
            raise ActuationBlocked('Scenario endpoint transition is not commissioned or currently ready')
        if before['version'] != request.expected_version:
            raise ActuationBlocked('Application route version changed')
        if before['binding'] and before['binding']['owner_id'] != request.owner_id:
            raise ActuationBlocked('Application route belongs to another intent')
        return {'version': before['version']}
    def mutate(self, request, before):
        self.preflight(request, before)
        transition = getattr(self.registry, 'scenario_transition_adapter', None)
        if request.action == 'bind_application_endpoint' and transition is not None and transition.authorized(request):
            return transition.apply(request, before)
        return self.registry.bind(request) if request.action == 'bind_application_endpoint' else self.registry.drain(
            request.target_id, request.owner_id, request.operation_id, request.expected_version)
    def observe(self, request, mutation):
        return self.inspect(request)
    def confirmed(self, request, observed):
        b = observed.get('binding') or {}
        proof = observed.get('scenario_transition')
        if proof is not None and (proof.get('installation_verified') is not True or proof.get('path_verified') is not True):
            return False
        return b.get('owner_id') == request.owner_id and b.get('operation_id') == request.operation_id and b.get('accepting') == (request.action == 'bind_application_endpoint')
    def restore(self, request, before, installed):
        transition = getattr(self.registry, 'scenario_transition_adapter', None)
        if transition is not None and transition.journal.read(transition.journal.key(request)):
            return transition.restore(request, before)
        restored=self.registry.restore_binding(request,before)
        baseline=before.get('binding')
        fields=('session_key','upf_target_id','upf_epoch','application_instance_id','application_pod_uid',
            'endpoint_revision','address','receiver_address','port','protocol','accepting', 'direction_ports', 'direction_containers')
        return {'restored':all(restored.get(k)==baseline.get(k) for k in fields) if baseline is not None else restored['accepting'] is False,
            'source':'server-service-route-registry/v1','binding':restored}

    def restoration_state(self, request, before, installed):
        """Read the compensation CAS and native baseline; never redispatch it."""
        transition = getattr(self.registry, 'scenario_transition_adapter', None)
        if transition is not None and transition.journal.read(transition.journal.key(request)):
            return transition.restoration_state(request)
        try:
            key='restore:'+request.target_id+':'+request.operation_id
            digest=compact_json_digest(before)
            record,refs=self.registry.journal.compensation(key,request.target_id)
            current=self.registry.read(request.target_id)
            if (not record or record[0]!=digest or refs or current!=json.loads(record[1])
                    or current['owner_id']!=request.owner_id or current['operation_id']!=request.operation_id+':restore'):
                return {'restored':False}
            baseline=before.get('binding')
            expected=baseline if baseline is not None else current
            if current['accepting']!=(baseline['accepting'] if baseline is not None else False):
                return {'restored':False}
            endpoint=self.registry.endpoint(expected['application_instance_id'])
            path=self.registry.session(expected['session_key'],endpoint['address'])
            if (endpoint.get('owner_id')!=request.owner_id or any(endpoint.get(k)!=expected.get(v) for k,v in (
                    ('pod_uid','application_pod_uid'),('endpoint_id','endpoint_id'),('endpoint_revision','endpoint_revision'),
                    ('address','address'),('receiver_address','receiver_address'),('receiver_pod','receiver_pod'),('port','port'),('protocol','protocol')))
                    or any(endpoint.get(k, {})!=expected.get(k, {}) for k in ('direction_ports','direction_containers'))
                    or any(path.get(k)!=expected.get(k) for k in ('upf_target_id','upf_epoch','receiver_peer'))):
                return {'restored':False}
            prior=before.get('native_path')
            if prior and any(_json(path.get(k))!=_json(prior.get(k)) for k in ('pfcp_seid','path_revision','pdr_ids','far_ids')):
                return {'restored':False}
            activity=getattr(self.registry,'application_activity_reader',None)
            if not callable(activity):return {'restored':False}
            proof=activity(expected['application_instance_id']);self.registry._fresh(proof)
            if proof.get('active_connections')!=0:return {'restored':False}
            # Fence the read across independent native probes as well.
            latest,refs=self.registry.journal.binding_fence(request.target_id)
            return {'restored':bool(latest and json.loads(latest[0])==current and not refs),
                'source':'native-service-route-restoration-read/v1','binding':current}
        except (ActuationBlocked,KeyError,TypeError,ValueError):
            return {'restored':False}


class ServiceFlowProvider:
    actions = ('start_service_flows', 'stop_service_flows')

    def __init__(self, resources, registry, snapshot_reader, *, loop_getter=None):
        self.resources, self.registry, self.snapshot_reader = resources, registry, snapshot_reader
        self.loop_getter = loop_getter
        registry.journal.initialize_flows()

    def capabilities(self):
        ready = (callable(self.snapshot_reader) and self.resources.service_routes is self.registry
            and callable(self.registry.native_reader) and callable(self.registry.session_reader))
        return tuple(Capability(action, 'configured' if ready else 'not_configured') for action in self.actions)

    def _key(self, request):
        return request.owner_id + ':' + request.operation_id + ':' + request.target_id + ':' + request.action

    def _scope(self, request):
        if set(request.parameters) != {'round_id', 'generation'} or not request.session_keys:
            raise ActuationBlocked('Exact round, generation and session flow scope required')
        snapshot = self.snapshot_reader()
        if snapshot.get('roundId') != request.parameters['round_id'] or snapshot.get('generation') != request.parameters['generation']:
            raise ActuationBlocked('Service flow round/generation changed')
        rows = session_rows(snapshot)
        def key(row):
            if row.get('sessionKey'):
                return row['sessionKey']
            # Match already commissioned route keys, never guess network scope.
            if not self.registry.has_session(snapshot, row):
                return None
            route = self.registry.for_session(snapshot, row)
            return route['session_key']
        selected = [r for r in rows if key(r) in request.session_keys]
        if len(selected) != len(request.session_keys):
            raise ActuationBlocked('Service flow session membership changed')
        for row in selected:
            route = self.registry.for_session(snapshot, row)
            if route['owner_id'] != request.owner_id:
                raise ActuationBlocked('Service flow route belongs to another intent')
        return snapshot, selected

    def inspect(self,request):
        value=self.registry.journal.flow_operation(self._key(request))
        return {'source':'native-service-flow-journal/v1','version':'absent' if value is None else value['version'],
            'execution':value}
    def preflight(self, request, before):
        if before['version'] != request.expected_version:
            raise ActuationBlocked('Service flow execution version changed')
        self._scope(request)
        return {'version': before['version']}

    def mutate(self, request, before):
        self.preflight(request, before)
        snapshot, selected = self._scope(request)
        value,created=self.registry.journal.begin_flow(self._key(request),request)
        if not created:
            return value

        async def run():
            jobs = await self.resources.traffic_jobs(snapshot)
            jobs = [j for j in jobs if (j.get('serviceRoute') or {}).get('session_key') in request.session_keys]
            if len(jobs) != 2 * len(selected) or any(not j.get('serviceRoute') for j in jobs):
                raise ActuationBlocked('Both directions must use exact commissioned application endpoints')
            # Sequential windows avoid rebinding an application's server port
            # while another one-shot native receiver still owns it.
            results = []
            for job in jobs:
                if self.snapshot_reader().get('generation') != snapshot['generation']:
                    raise ActuationBlocked('Service flow generation changed before dispatch')
                job['flowOperationId'] = request.operation_id
                window = await self.resources.sample(job)
                route = job['serviceRoute']
                if (window.get('source') != 'native-iperf3-receiver' or not window.get('flow_id')
                        or not window.get('client') or not window.get('server')):
                    raise ActuationBlocked('Native application receiver flow identity and raw reports required')
                from backend.onprem.domain.intents.effect_evidence import PathEvidence
                forwarding = compact_json_digest(route)
                receiver = compact_json_digest({'client':window['client'],'server':window['server']})
                path = PathEvidence(evidence_id=hashlib.sha256((forwarding+receiver+window['flow_id']).encode()).hexdigest(),
                    intent_id=request.owner_id, operation_id=request.operation_id, round_id=snapshot['roundId'],
                    generation=snapshot['generation'], session_key=route['session_key'], upf_target_id=route['upf_target_id'],
                    upf_epoch=route['upf_epoch'], pfcp_seid=str(route['pfcp_seid']), pdr_ids=tuple(route['pdr_ids']),
                    far_ids=tuple(route['far_ids']), application_instance_id=route['application_instance_id'],
                    application_pod_uid=route['application_pod_uid'], endpoint_revision=route['endpoint_revision'],
                    flow_id=window['flow_id'], receiver_id=window['receiverPodUid'],
                    native_evidence_refs=('forwarding:'+forwarding,'receiver:'+receiver),
                    window_started_at=window['startedAt'], observed_at=window['finishedAt'])
                window.update(serviceRoute=route,pathEvidence=path.to_dict(),flow_operation_id=request.operation_id)
                results.append(window)
            return results

        def prove_stopped_and_release():
            if not self.resources._traffic_absent(self.resources._pods()):
                raise ActuationBlocked('Native service flow processes are not independently absent')
            leases=self.registry.journal.flow_leases()
            selected_leases = [(flow_id, route) for flow_id, route in leases if route['owner_id'] == request.owner_id
                and route['round_id'] == snapshot['roundId'] and route['generation'] == snapshot['generation']
                and route['session_key'] in request.session_keys
                and route.get('flow_operation_id',route['operation_id']) == request.operation_id]
            activity = getattr(self.registry, 'application_activity_reader', None)
            if selected_leases and not callable(activity):
                raise ActuationBlocked('Independent application flow activity reader unavailable')
            for target in {r['application_instance_id'] for _,r in selected_leases}:
                proof = activity(target)
                self.registry._fresh(proof)
                if proof.get('active_connections') != 0:
                    raise ActuationBlocked('Application has active or unknown native flow activity')
            for flow_id, route in selected_leases:
                self.registry.release_flow(flow_id, route)

        if request.action == 'start_service_flows':
            if self.loop_getter is not None:
                loop = self.loop_getter()
                if loop is None or loop.is_closed():
                    raise ActuationBlocked('Owning service flow event loop is unavailable')
                results = asyncio.run_coroutine_threadsafe(run(), loop).result(timeout=2*len(selected)*(self.resources.duration+35))
            else:
                results = asyncio.run(run())
            value.update(state='complete', version='2', windows=results, receiver_effect_verified=False)
        else:
            # Bounded windows stop through the existing worker cleanup protocol.
            # Unknown or still-live processes keep leases; never infer absence
            # from elapsed time or terminate other services to clear a fence.
            prove_stopped_and_release()
            value.update(state='complete', version='2', native_processes_absent=True)
        self.registry.journal.complete_flow(self._key(request),value)
        return value

    def observe(self, request, mutation):
        return self.inspect(request)

    def confirmed(self, request, observed):
        execution = observed.get('execution') or {}
        return execution.get('state') == 'complete' and execution.get('owner_id') == request.owner_id and execution.get('operation_id') == request.operation_id

    def verify_effect_window(self, receipt, effect):
        """Join evaluated receiver proofs to this operation's durable native windows."""
        from backend.onprem.domain.intents.effect_evidence import PathEvidence
        try:
            request = receipt.request
            execution = receipt.installed['execution']
            if (request.action != 'start_service_flows' or execution['state'] != 'complete'
                    or execution['owner_id'] != request.owner_id or execution['operation_id'] != request.operation_id
                    or effect['owner_id'] != request.owner_id or effect['operation_id'] != request.operation_id
                    or not set(request.session_keys).issubset(effect['session_keys'])):
                return False
            start, end = effect['window_started_at'], effect['observed_at']
            import math
            if not all(isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)
                       for v in (start, end, receipt.started_at)) or not start < end:
                return False
            evaluated = {_json(PathEvidence.from_dict(p).to_dict()) for p in effect['receiver_path_evidence']}
            windows = execution['windows']
            if len(windows) != 2 * len(request.session_keys):
                return False
            scope = set()
            for window in windows:
                proof = PathEvidence.from_dict(window['pathEvidence'])
                if (proof.intent_id != request.owner_id or proof.operation_id != request.operation_id
                        or proof.round_id != request.parameters['round_id'] or proof.generation != request.parameters['generation']
                        or proof.session_key not in request.session_keys or proof.flow_id != window['flow_id']
                        or proof.window_started_at != window['startedAt'] or proof.observed_at != window['finishedAt']
                        or proof.window_started_at < receipt.started_at
                        or not start <= proof.window_started_at < proof.observed_at <= end
                        or _json(proof.to_dict()) not in evaluated or window['direction'] not in ('ul', 'dl')):
                    return False
                scope.add((proof.session_key, window['direction']))
            return scope == {(key, direction) for key in request.session_keys for direction in ('ul', 'dl')}
        except (KeyError, TypeError, ValueError, AttributeError):
            return False

    def restore(self, request, before, installed):
        if not self.resources._traffic_absent(self.resources._pods()):
            raise ActuationBlocked('Native service flow compensation requires independently proved absence')
        snapshot, _ = self._scope(request)
        leases=self.registry.journal.flow_leases()
        selected = [(flow_id, route) for flow_id, route in leases if route['owner_id']==request.owner_id
            and route['round_id']==snapshot['roundId'] and route['generation']==snapshot['generation']
            and route['session_key'] in request.session_keys
            and route.get('flow_operation_id',route['operation_id']) == request.operation_id]
        activity = getattr(self.registry,'application_activity_reader',None)
        for target in {route['application_instance_id'] for _,route in selected}:
            if not callable(activity):raise ActuationBlocked('Independent application activity reader unavailable')
            proof=activity(target);self.registry._fresh(proof)
            if proof.get('active_connections')!=0:
                raise ActuationBlocked('Native application flow compensation cannot prove absence')
        for flow_id,route in selected:self.registry.release_flow(flow_id,route)
        targets={route['application_instance_id'] for _,route in selected}
        targets.update(w['serviceRoute']['application_instance_id'] for w in (installed.get('execution') or {}).get('windows',()))
        # Even an empty lease set needs independent receiver quiescence proof.
        for row in session_rows(snapshot):
            if self.registry.has_session(snapshot,row):
                route=self.registry.for_session(snapshot,row)
                if route['session_key'] in request.session_keys:targets.add(route['application_instance_id'])
        for target in targets:
            if not callable(activity):raise ActuationBlocked('Independent application activity reader unavailable')
            proof=activity(target);self.registry._fresh(proof)
            if proof.get('active_connections')!=0:raise ActuationBlocked('Native application flow absence unknown')
        record={'digest':compact_json_digest({'request':request.to_dict(),'before':before,'installed':installed}),
            'targets':sorted(targets),'owner_id':request.owner_id,'operation_id':request.operation_id}
        self.registry.journal.record_flow_restoration(self._key(request),record)
        return {'restored': True, 'source': 'native-owned-service-flow-absence', 'receiver_effect_verified': False}

    def restoration_state(self, request, before, installed):
        """Independently read exact-flow absence after a recorded compensation."""
        try:
            snapshot=self.snapshot_reader()
            if snapshot.get('roundId')!=request.parameters['round_id'] or snapshot.get('generation')!=request.parameters['generation']:
                return {'restored':False}
            record=self.registry.journal.flow_restoration(self._key(request))
            if record is None:return {'restored':False}
            digest=compact_json_digest({'request':request.to_dict(),'before':before,'installed':installed})
            if record['digest']!=digest or record['owner_id']!=request.owner_id or record['operation_id']!=request.operation_id:
                return {'restored':False}
            if not self.resources._traffic_absent(self.resources._pods()):return {'restored':False}
            activity=getattr(self.registry,'application_activity_reader',None)
            for target in record['targets']:
                if not callable(activity):return {'restored':False}
                proof=activity(target);self.registry._fresh(proof)
                if proof.get('active_connections')!=0:return {'restored':False}
            leases=self.registry.journal.leased_routes()
            owned=[r for r in leases if r['owner_id']==request.owner_id
                and r['round_id']==request.parameters['round_id'] and r['generation']==request.parameters['generation']
                and r['session_key'] in request.session_keys
                and r.get('flow_operation_id',r['operation_id'])==request.operation_id]
            return {'restored':not owned,'source':'native-owned-service-flow-absence-read/v1','receiver_effect_verified':False}
        except (ActuationBlocked,KeyError,TypeError,ValueError):
            return {'restored':False}
