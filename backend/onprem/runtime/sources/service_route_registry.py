"""Read commissioned native service routes and project their observed city flow bindings."""
from backend.onprem.core.time_codec import EVIDENCE_MAX_AGE_SECONDS
from backend.onprem.domain.intents.contracts import compact_json_digest
import json
import math
import time
import hashlib
from backend.onprem.core.errors import ActuationBlocked
from pathlib import Path


def _native_route_wire(route):
    """Preserve exact native IDs across immutable tuple / JSON array boundaries."""
    value = dict(route)
    for field in ('pdr_ids', 'far_ids'):
        if field in value:
            if type(value[field]) not in (tuple, list):
                raise ActuationBlocked('Native route ID array unavailable')
            value[field] = list(value[field])
    return value


class CurrentRouteResources:
    """Late bound native resource ports installed by the system lifespan."""
    def __init__(self, resource_reader, registry):
        self.resource_reader, self.service_routes = resource_reader, registry

    def current(self):
        resources = self.resource_reader()
        if resources is None:
            raise ActuationBlocked('Current native scenario resources are unavailable')
        resources.service_routes = self.service_routes
        authority = getattr(resources, 'city_native_dispatch_authority', None)
        if authority is not None:
            resources.configure_city_dispatch(authority)
        return resources

    @property
    def duration(self):
        return self.current().duration

    def _pods(self):
        return self.current()._pods()

    def _traffic_absent(self, pods):
        return self.current()._traffic_absent(pods)

    async def traffic_jobs(self, snapshot):
        return await self.current().traffic_jobs(snapshot)

    async def sample(self, job):
        return await self.current().sample(job)


class ServiceRouteRegistry:
    """Native readers establish identity; SQLite fences routes and active flow leases."""
    def __init__(self, path, *, native_reader=None, session_reader=None, clock=time.time, maximum_age=EVIDENCE_MAX_AGE_SECONDS,
                 initialize=True):
        self.path = Path(path)
        if initialize:
            self.path.parent.mkdir(parents=True, exist_ok=True)
        self.native_reader, self.session_reader = native_reader, session_reader
        self.clock, self.maximum_age = clock, maximum_age
        from backend.onprem.storage.intents.applications import ServiceRouteJournal
        self.journal=ServiceRouteJournal(self.path, initialize=initialize)

    def with_session_reader(self, reader):
        """Read-only scope clone; no shared target or dispatch-authority mutation.

        Action callers must bind their exact dispatch authority explicitly. A
        newly resolved observation reader never conveys operation permission.
        """
        return ServiceRouteRegistry(self.path, native_reader=self.native_reader,
            session_reader=reader, clock=self.clock, maximum_age=self.maximum_age, initialize=False)

    def _fresh(self, value):
        at = value.get('observed_at')
        if type(at) not in (int, float) or not math.isfinite(at) or not 0 <= self.clock() - at <= self.maximum_age:
            raise ActuationBlocked('Fresh native route evidence required')

    def for_current_capture(self, capture, *, run_identity):
        from backend.onprem.runtime.sources.services import CurrentSessionCapture
        if type(capture) is not CurrentSessionCapture:
            raise ActuationBlocked('Live current session capture required')
        capture.assert_current(run_identity=run_identity)
        reader = _CurrentServiceRouteRegistry(self.path, native_reader=self.native_reader,
            session_reader=capture.scoped_paths, clock=self.clock, initialize=False)
        reader._capture, reader._run_identity = capture, run_identity
        return reader

    def for_current_operation(self, capture_factory):
        """Qualify each public read/lease operation, never cache a live cut."""
        if not callable(capture_factory):
            raise ActuationBlocked('Current native capture factory required')
        registry = _CurrentOperationServiceRouteRegistry(self.path,
            native_reader=self.native_reader, session_reader=self.session_reader,
            clock=self.clock, maximum_age=self.maximum_age, initialize=False)
        registry._capture_factory = capture_factory
        return registry

    def endpoint(self, target):
        if not callable(self.native_reader):
            raise ActuationBlocked('Native application endpoint reader is not configured')
        value = self.native_reader(target)
        self._fresh(value)
        if (value.get('target_id') != target or value.get('ready') is not True
                or any(not value.get(k) for k in ('pod_uid', 'endpoint_id', 'endpoint_revision', 'address', 'receiver_pod'))):
            raise ActuationBlocked('Independent ready application endpoint required')
        return value

    def session(self, key, endpoint=None):
        if not callable(self.session_reader):
            raise ActuationBlocked('Independent exact-session path reader is not configured')
        route_read = getattr(self.session_reader, 'for_endpoint', None)
        value = route_read(key, endpoint) if endpoint is not None and callable(route_read) else self.session_reader(key)
        self._fresh(value)
        if (value.get('session_key') != key or value.get('pdr_far_verified') is not True
                or any(not value.get(k) for k in ('upf_target_id', 'upf_epoch', 'pfcp_seid', 'path_revision', 'receiver_peer'))):
            raise ActuationBlocked('Installed exact-session PDR/FAR evidence required')
        return value



    def inspect_application(self, target_id):
        if not callable(self.native_reader):
            raise ActuationBlocked('Native application endpoint reader is not configured')
        endpoint = self.native_reader(target_id)
        self._fresh(endpoint)
        if endpoint.get('target_id') != target_id:
            raise ActuationBlocked('Native application target differs')
        return self.journal.inspect_application(target_id,endpoint)
    def begin_drain_application(self, target_id, owner_id, operation_id, expected_version):
        return self.set_accepting(target_id, False, owner_id, operation_id, expected_version)

    def set_accepting(self, target_id, accepting, owner_id, operation_id, expected_version):
        if type(accepting) is not bool:
            raise ActuationBlocked('Explicit endpoint admission state required')
        if accepting:
            endpoint = self.endpoint(target_id)
        else:
            endpoint = self.native_reader(target_id)
            self._fresh(endpoint)
            if endpoint.get('target_id') != target_id:
                raise ActuationBlocked('Native drain application identity differs')
        return self.journal.set_accepting(target_id,accepting,owner_id,operation_id,expected_version,endpoint)
    def read(self,binding_id):
        return self.journal.read(binding_id)
    def bind(self, request):
        endpoint, path = self._binding_sources(request)
        return self._bind_qualified(request, endpoint, path)

    def _binding_sources(self, request):
        """Read only; a current caller closes these sources before journal CAS."""
        p = request.parameters
        if len(request.session_keys) != 1:
            raise ActuationBlocked('One exact existing session is required for an application route')
        endpoint = self.endpoint(p['application_instance_id'])
        path = self.session(request.session_keys[0], endpoint['address'])
        return endpoint, path

    def _bind_qualified(self, request, endpoint, path):
        """Original exact ownership/round claim/replay/journal transition."""
        p = request.parameters
        if endpoint.get('owner_id') != request.owner_id or path['upf_target_id'] != p['upf_target_id'] or path['upf_epoch'] != p['upf_epoch']:
            raise ActuationBlocked('Application/session ownership or UPF path differs')
        reader = getattr(self,'city_round_reader',None)
        snapshot = reader() if callable(reader) else None
        if not isinstance(snapshot,dict) or snapshot.get('allocationMode') != 'continuous':
            return self.journal.bind(request,endpoint,path)
        authority = getattr(self,'city_native_dispatch_authority',None)
        if (authority is None or p.get('round_id') != snapshot.get('roundId')
                or p.get('generation') != snapshot.get('generation')):
            raise ActuationBlocked('City route bind lacks exact native dispatch authority')
        command_id = 'city-bind-' + hashlib.sha256((request.owner_id+':'+request.operation_id+':'+request.target_id).encode()).hexdigest()[:48]
        saved = self.read(request.target_id)
        if saved and saved.get('operation_id') == request.operation_id and saved.get('owner_id') == request.owner_id:
            # The journal itself checks the original request digest on replay.
            value = self.journal.bind(request,endpoint,path)
            if self.read(request.target_id) != value:
                raise ActuationBlocked('City route binding journal readback changed')
            pending = authority.outstanding_city_native_dispatch(snapshot['roundId'])
            if any(row.get('command_id') == command_id for row in pending):
                authority.finish_city_native_dispatch(command_id,'route-binding-'+hashlib.sha256(
                    json.dumps(value,sort_keys=True,allow_nan=False).encode()).hexdigest())
            return value
        claimed = authority.claim_city_native_dispatch(snapshot['roundId'],snapshot['allocationId'],snapshot['demandId'],
            snapshot['generation'],command_id,'route_bind',snapshot['sequence'])
        if not claimed['dispatch_permitted']:
            raise ActuationBlocked('City route binding requires original journal readback')
        value = self.journal.bind(request,endpoint,path)
        if self.read(request.target_id) != value:
            raise ActuationBlocked('City route binding journal readback changed')
        authority.finish_city_native_dispatch(command_id,'route-binding-'+hashlib.sha256(
            json.dumps(value,sort_keys=True,allow_nan=False).encode()).hexdigest())
        return value
    def drain(self,binding_id,owner_id,operation_id,expected_version):
        return self.journal.drain(binding_id,owner_id,operation_id,expected_version)
    def restore_binding(self, request, before):
        """Restore a frozen native baseline only after exact owned flows drain."""
        current=self.read(request.target_id)
        if not current or current['owner_id']!=request.owner_id:
            raise ActuationBlocked('Endpoint compensation ownership changed')
        baseline=before.get('binding')
        if baseline is not None and (baseline.get('owner_id') != request.owner_id
                or type(baseline.get('accepting')) is not bool):
            raise ActuationBlocked('Original endpoint baseline ownership changed')
        # An inactive baseline is a CAS tombstone, not an installed native
        # route. Keep it inactive without inventing an active path proof.
        if baseline is not None and baseline['accepting']:
            endpoint=self.endpoint(baseline['application_instance_id'])
            path=self.session(baseline['session_key'],endpoint['address'])
            prior_path=before.get('native_path')
            if (not prior_path or endpoint.get('owner_id')!=request.owner_id or path['pfcp_seid']!=prior_path['pfcp_seid']
                    or path['upf_target_id']!=baseline['upf_target_id'] or path['upf_epoch']!=baseline['upf_epoch']
                    or any(endpoint.get(k)!=baseline.get(v) for k,v in (
                        ('pod_uid','application_pod_uid'),('endpoint_id','endpoint_id'),('endpoint_revision','endpoint_revision'),
                        ('address','address'),('receiver_address','receiver_address'),('receiver_pod','receiver_pod'),('port','port'),('protocol','protocol')))
                    or any(endpoint.get(k, {}) != baseline.get(k, {}) for k in ('direction_ports','direction_containers'))):
                raise ActuationBlocked('Original native application/session baseline changed')
        activity=getattr(self,'application_activity_reader',None)
        if not callable(activity):raise ActuationBlocked('Independent application flow absence reader unavailable')
        proof=activity(current['application_instance_id']);self._fresh(proof)
        if proof.get('active_connections')!=0:
            raise ActuationBlocked('Endpoint compensation requires native application flow absence')
        return self.journal.restore_binding(request,before,current)
    def _session_route(self, snapshot, session):
        key = session.get('sessionKey')
        rows=self.journal.bindings()
        matches = [b for b in rows if b['accepting'] and b['round_id'] == snapshot['roundId']
            and b['generation'] == snapshot['generation'] and (b['session_key'] == key if key else
                json.loads(b['session_key'])[1:] == [session['supi'], int(session['sessionId']), session['smContextRef']])]
        if len(matches) != 1:
            raise ActuationBlocked('Exactly one current application route is required')
        return matches[0]

    def for_session(self, snapshot, session):
        route = self._session_route(snapshot, session)
        key = route['session_key']
        endpoint = self.endpoint(route['application_instance_id'])
        path = self.session(key, endpoint['address'])
        return self._qualify_route(route, endpoint, path)

    def recheck_session(self, snapshot, session, original):
        """Independently sample the pinned endpoint and the path to its exact IP."""
        from concurrent.futures import ThreadPoolExecutor
        from contextvars import copy_context
        if type(self) is not ServiceRouteRegistry:
            raise ActuationBlocked('Detached service route required for terminal read')
        route = self._session_route(snapshot,session)
        if any(route[k]!=original[k] for k in ('binding_id','version','address','session_key',
                'application_instance_id','application_pod_uid','endpoint_revision','owner_id')):
            raise ActuationBlocked('Closing route no longer matches the original service binding')
        with ThreadPoolExecutor(max_workers=2) as pool:
            endpoint = pool.submit(copy_context().run,self.endpoint,route['application_instance_id'])
            path = pool.submit(copy_context().run,self.session,route['session_key'],route['address'])
            return self._qualify_route(route,endpoint.result(),path.result())

    @staticmethod
    def _qualify_route(route, endpoint, path):
        if (endpoint.get('owner_id') != route['owner_id'] or endpoint['pod_uid'] != route['application_pod_uid'] or endpoint['endpoint_revision'] != route['endpoint_revision']
                or endpoint['address'] != route['address'] or path['receiver_peer'] != route['receiver_peer']
                or path['upf_target_id'] != route['upf_target_id'] or path['upf_epoch'] != route['upf_epoch']):
            raise ActuationBlocked('Native application/session route changed')
        if (any(endpoint.get(name) != route.get(name) for name in
                ('endpoint_id', 'port', 'receiver_address', 'receiver_pod'))
                or endpoint.get('workload_protocol', endpoint.get('protocol')) != route.get('protocol')):
            raise ActuationBlocked('Native application endpoint identity or transport changed')
        if any(endpoint.get(k, {}) != route.get(k, {}) for k in ('direction_ports', 'direction_containers')):
            raise ActuationBlocked('Native directional application route changed')
        value = {**route, 'path_revision': path['path_revision'], 'pfcp_seid': path['pfcp_seid'],
            'application_owner_id': endpoint.get('owner_id'),
            'application_run_id': endpoint.get('scenario_run_id'),
            'observed_at': min(endpoint['observed_at'], path['observed_at']),
            'native_path_verified': True, 'path_evidence_source': path.get('source', 'native-exact-session-pdr-far'),
            'receiver_effect_verified': False, 'pdr_ids': path.get('pdr_ids', ()), 'far_ids': path.get('far_ids', ())}
        return _native_route_wire(value)

    def observe_bindings(self, snapshot, sessions):
        bindings = [self.for_session(snapshot, session) for session in sessions]
        if not bindings:
            raise ActuationBlocked('No service routes to observe')
        return {'source': 'native-service-route-path/v1', 'observed_at': min(b['observed_at'] for b in bindings),
            'bindings': bindings, 'revision': compact_json_digest([{k:v for k,v in b.items() if k != 'observed_at'} for b in bindings]),
            'receiver_effect_verified': False}

    def has_session(self, snapshot, session):
        key = session.get('sessionKey')
        bindings=self.journal.bindings()
        return any(b['accepting'] and b['round_id'] == snapshot['roundId'] and b['generation'] == snapshot['generation']
            and (b['session_key'] == key if key else json.loads(b['session_key'])[1:] ==
                [session['supi'], int(session['sessionId']), session['smContextRef']]) for b in bindings)

    def receiver_windows(self, snapshot, sessions):
        """Only current exact-route native receiver records, retaining original clocks."""
        expected = {self.for_session(snapshot, row)['session_key']: self.for_session(snapshot, row) for row in sessions
            if self.has_session(snapshot, row)}
        operations=self.journal.flow_operations()
        result = []
        for operation in operations:
            if operation.get('state') != 'complete':
                continue
            for window in operation.get('windows', ()):
                route = window.get('serviceRoute') or {}
                key = route.get('session_key')
                current = expected.get(key)
                if current is None or window.get('source') != 'native-iperf3-receiver':
                    continue
                if any(route.get(k) != current.get(k) for k in ('binding_id', 'version', 'endpoint_revision',
                        'application_pod_uid', 'upf_epoch', 'path_revision', 'pfcp_seid')):
                    continue
                if (window.get('receiverPodUid') != current['application_pod_uid'] or window.get('endpoint') != current['address']
                        or window.get('port') != current.get('direction_ports', {}).get(window.get('direction'), current['port'])
                        or window.get('direction') not in {'ul','dl'}):
                    continue
                from backend.onprem.domain.intents.effect_evidence import PathEvidence
                try:
                    proof = PathEvidence.from_dict(window.get('pathEvidence'))
                except Exception:
                    continue
                if (proof.session_key != key or proof.flow_id != window.get('flow_id')
                        or proof.operation_id != window.get('flow_operation_id')
                        or proof.round_id != snapshot['roundId'] or proof.generation != snapshot['generation']
                        or proof.application_pod_uid != current['application_pod_uid']
                        or proof.endpoint_revision != current['endpoint_revision']):
                    continue
                start, end = window.get('startedAt'), window.get('finishedAt')
                if not self._window_current(start, end):
                    continue
                if any(type(window.get(k)) not in (int,float) or not math.isfinite(window[k]) or window[k] < 0
                        for k in ('receivedMbps','offeredObservedMbps','receivedBytes','packets','lostPackets')):
                    continue
                result.append({k:v for k,v in window.items() if k not in {'client','server'}})
        # For each exact session/direction only the newest accepted window is evidence.
        latest = {}
        for window in result:
            key = (window['serviceRoute']['session_key'], window['direction'])
            if key not in latest or window['finishedAt'] > latest[key]['finishedAt']:
                latest[key] = window
        return list(latest.values())

    def _window_current(self, start, end):
        return (type(start) in (int, float) and type(end) in (int, float)
                and start < end <= self.clock() and 0 <= self.clock()-end <= self.maximum_age)

    def acquire_flow(self,flow_id,route):
        # Native path readers expose immutable ID tuples; SQLite persists JSON
        # arrays. Compare the exact wire representation without coercing IDs,
        # reordering them, or turning absent/unknown evidence into empty arrays.
        route = _native_route_wire(route)
        reader = getattr(self,'city_round_reader',None)
        snapshot = reader() if callable(reader) else None
        if not isinstance(snapshot,dict) or snapshot.get('allocationMode') != 'continuous':
            return self.journal.acquire_flow(flow_id,route)
        authority = getattr(self,'city_native_dispatch_authority',None)
        if (authority is None or route.get('round_id') != snapshot.get('roundId')
                or route.get('generation') != snapshot.get('generation')):
            raise ActuationBlocked('City flow lease lacks exact round dispatch authority')
        command_id = 'city-route-' + hashlib.sha256(flow_id.encode()).hexdigest()[:48]
        saved = dict(self.journal.flow_leases()).get(flow_id)
        if saved == route:
            pending = authority.outstanding_city_native_dispatch(snapshot['roundId'])
            if any(row['command_id'] == command_id and row['kind'] == 'route_lease' for row in pending):
                authority.finish_city_native_dispatch(command_id,'route-journal-'+hashlib.sha256(
                    json.dumps(saved,sort_keys=True,allow_nan=False).encode()).hexdigest())
            return saved
        claim = authority.claim_city_native_dispatch(snapshot['roundId'],snapshot['allocationId'],snapshot['demandId'],
            snapshot['generation'],command_id,'route_lease',snapshot['sequence'])
        if not claim['dispatch_permitted']:
            saved = dict(self.journal.flow_leases()).get(flow_id)
            if saved != route:
                raise ActuationBlocked('City flow lease outcome requires exact journal readback')
            return saved
        # The round claim remains in-flight while the independent route journal
        # commits. A racing drain must wait for this exact readback.
        value = self.journal.acquire_flow(flow_id,route)
        saved = dict(self.journal.flow_leases()).get(flow_id)
        if saved != value or saved != route:
            raise ActuationBlocked('City flow lease journal readback changed')
        authority.finish_city_native_dispatch(command_id,'route-journal-'+hashlib.sha256(
            json.dumps(saved,sort_keys=True,allow_nan=False).encode()).hexdigest())
        return value
    def release_flow(self,flow_id,route):
        return self.journal.release_flow(flow_id,route)


class _CurrentRouteReadView:
    """Operation-bound pure-read surface; never exposes journal/dispatch APIs."""
    __slots__ = ('_registry', '_capture')

    def __init__(self, registry, capture):
        self._registry, self._capture = registry, capture

    def endpoint(self, target):
        self._capture.assert_current(run_identity=self._capture._run.identity)
        return self._registry.endpoint(target)

    def session(self, key, endpoint=None):
        self._capture.assert_current(run_identity=self._capture._run.identity)
        return self._registry.session(key, endpoint)

    def inspect_application(self, target):
        self._capture.assert_current(run_identity=self._capture._run.identity)
        return self._registry.inspect_application(target)


class _CurrentOperationServiceRouteRegistry(ServiceRouteRegistry):
    def _qualified(self):
        from backend.onprem.runtime.sources.services import CurrentSessionCapture
        capture = self._capture_factory()
        if type(capture) is not CurrentSessionCapture:
            raise ActuationBlocked('Native operation requires a live current capture')
        try:
            registry = self.for_current_capture(capture, run_identity=capture._run.identity)
        except BaseException:
            capture.revoke()
            raise
        return capture, registry

    def _consume_qualified(self, consumer):
        """Private operation kernel, including bind's pre-write pure sources."""
        import inspect
        if not callable(consumer) or inspect.iscoroutinefunction(consumer):
            raise ActuationBlocked('Synchronous current route consumer required')
        capture, registry = self._qualified()
        with capture:
            result = consumer(registry)
            if inspect.isawaitable(result):
                if inspect.iscoroutine(result):
                    result.close()
                raise ActuationBlocked('Current route consumer cannot defer work across closure')
            if result is registry or result is capture:
                raise ActuationBlocked('Current route consumer must materialize its result')
            return result

    def consume_current(self, consumer):
        """Materialize only pure reads under one same-worker source cut."""
        if not callable(consumer):
            raise ActuationBlocked('Synchronous current route consumer required')
        def materialize(registry):
            view = _CurrentRouteReadView(registry, registry._capture)
            result = consumer(view)
            if result is view or callable(result):
                raise ActuationBlocked('Current route consumer must materialize its result')
            return result
        return self._consume_qualified(materialize)

    def endpoint(self, target):
        return self.consume_current(lambda registry: registry.endpoint(target))

    def session(self, key, endpoint=None):
        return self.consume_current(lambda registry: registry.session(key, endpoint))

    def inspect_application(self, target_id):
        return self.consume_current(lambda registry: registry.inspect_application(target_id))

    def bind(self, request):
        endpoint, path = self._consume_qualified(lambda registry: registry._binding_sources(request))
        # Terminal source closure completed above. The original journal and
        # exact round claim/CAS/readback below must not re-read legacy sources
        # or compare the old cut after our own journal mutation.
        return self._bind_qualified(request, endpoint, path)

    def bind_for_session(self, request, snapshot, session):
        """Return the route from the closed bind cut and its journal readback."""
        endpoint, path = self._consume_qualified(lambda registry: registry._binding_sources(request))
        self._bind_qualified(request, endpoint, path)
        route = self._session_route(snapshot, session)
        return self._qualify_route(route, endpoint, path)

    def for_session(self, snapshot, session):
        return self._consume_qualified(lambda registry: registry.for_session(snapshot, session))

    def acquire_flow(self, flow_id, route):
        capture, registry = self._qualified()
        # Source closure occurs BEFORE our own journal mutation. Never compare
        # the pre-write cut against the legitimate new lease afterwards.
        with capture:
            expected = registry.for_session(
                {'roundId': route.get('round_id'), 'generation': route.get('generation')},
                {'sessionKey': route.get('session_key')})
            def stable(value):
                # Listener lease metadata is validated by the existing journal
                # admission below. It is not part of the native route identity.
                return {k: v for k, v in _native_route_wire(value).items() if k not in
                    {'observed_at', 'flow_operation_id', 'flow_direction', 'flow_port', 'flow_container'}}
            if stable(route) != stable(expected):
                raise ActuationBlocked('Current native flow route differs from qualified binding')
        return super().acquire_flow(flow_id, route)


class _CurrentServiceRouteRegistry(ServiceRouteRegistry):
    def _fresh(self, value):
        self._capture.assert_current(run_identity=self._run_identity)
        stamp = value.get('observed_at')
        if type(stamp) not in (int, float) or not math.isfinite(stamp) or stamp > self.clock():
            raise ActuationBlocked('Current native route clock invalid')

    def with_session_reader(self, reader):
        if reader is not self._capture.scoped_paths:
            raise ActuationBlocked('Current route reader belongs to another source cut')
        return self.for_current_capture(self._capture, run_identity=self._run_identity)

    def _window_current(self, start, end):
        self._capture.assert_current(run_identity=self._run_identity)
        return (all(type(n) in (int, float) and math.isfinite(n) for n in (start, end))
                and start < end <= self.clock())

class CityFlowFactReader:
    """Join native child processes to exact durable routes; never lease => traffic.

    Consumes the already-fenced application census from the background capture.
    Positive bindings are not workload measurements or permission to run AI.
    """
    def __init__(self, registry, *, commission, namespace, clock=time.time):
        if type(registry) not in (ServiceRouteRegistry, _CurrentServiceRouteRegistry):
            raise ValueError('Existing service route registry required')
        if type(registry) is _CurrentServiceRouteRegistry:
            registry._capture.assert_current(run_identity=registry._run_identity)
        self.registry, self.commission, self.namespace, self.clock = registry, commission, namespace, clock

    def with_session_reader(self, reader):
        return CityFlowFactReader(self.registry.with_session_reader(reader), commission=self.commission,
            namespace=self.namespace, clock=self.clock)

    def capture_current(self, *, session_capture, run_identity, qualified_routes=None, **arguments):
        from backend.onprem.runtime.sources.services import CurrentSessionCapture
        from backend.onprem.domain.city.evidence import current_capture_scope
        import msgspec
        if type(session_capture) is not CurrentSessionCapture:
            raise ActuationBlocked('Live current session capture required for flow capture')
        session_capture.assert_current(run_identity=run_identity)
        if arguments.get('session_snapshot') != session_capture.snapshot:
            raise ActuationBlocked('Current flow and session source cuts differ')
        registry = self.registry.for_current_capture(session_capture, run_identity=run_identity)
        reader = _CurrentCityFlowFactReader(registry, commission=self.commission,
                                           namespace=self.namespace, clock=self.clock)
        reader._qualified_routes = {}
        with current_capture_scope(session_capture, run_identity=run_identity):
            fragment = reader.capture(**arguments)
        if fragment.evidence.completeness != 'complete' or fragment.collection_issues:
            raise ActuationBlocked('Complete current flow source required')
        merged = msgspec.structs.replace(session_capture.snapshot, flows=fragment.flows,
            collection_receipts=(*session_capture.snapshot.collection_receipts, *fragment.collection_receipts))
        expected_routes = registry.journal.observation_census()
        def close_routes():
            if registry.journal.observation_census() != expected_routes:
                raise ActuationBlocked('Current flow route journal changed')
        handle = session_capture.with_snapshot(merged, run_identity=run_identity, closing_check=close_routes)
        if qualified_routes is not None:
            qualified_routes.update(reader._qualified_routes)
        return handle

    def _receipt_current(self, receipt, now):
        return receipt.observed_at <= now < receipt.valid_until

    def _capture_end(self, census, deadline):
        return min(census['expiresAt'], deadline.timestamp())

    def _flow_end(self, expires, endpoint, path):
        return min(expires, endpoint['observed_at'] + self.registry.maximum_age,
                   path.get('valid_until', path['observed_at'] + self.registry.maximum_age))

    def _proof_until(self, expires, utc):
        return utc(expires)

    def capture(self, *, snapshot_revision, deadline_at, application_receipt, instance_snapshot,
                population_frame, session_snapshot):
        import msgspec
        from uuid import UUID
        from backend.onprem.domain.city.evidence import evidence_problem
        from backend.onprem.domain.city.observations import CitySnapshot
        expected = (self.commission.city.definition.city_id, self.commission.city.config_revision, snapshot_revision, 'city')
        for snapshot in (instance_snapshot, session_snapshot):
            if (type(snapshot) is not CitySnapshot or (snapshot.city_id, snapshot.config_revision,
                    snapshot.snapshot_revision, snapshot.scope) != expected):
                raise ActuationBlocked('Exact city/config/revision session and instance snapshots required')
        session_snapshot = msgspec.convert(msgspec.to_builtins(session_snapshot), type=CitySnapshot, strict=True)
        from datetime import datetime, timezone
        now = datetime.fromtimestamp(self.clock(), timezone.utc)
        identities = {b.supi: b.ue_id for b in self.commission.bindings}
        native_paths, session_keys = {}, {}
        sessions = session_snapshot.sessions or ()
        for receipt in session_snapshot.collection_receipts:
            if receipt.source != 'native-smf+gtp5g-pdr-far+n6-nat/v1':
                continue
            path = json.loads(receipt.payload_json)
            native = path['native_session']
            matches = [s for s in sessions if s.key.ue_id == identities.get(native['supi'])
                and s.key.pdu_session_id == native['sessionId']
                and json.loads(s.key.generation)[1:] == [UUID(path['smf_boot_epoch']).hex, native['smContextRef']]
                and (s.dnn, s.sst, s.sd, s.ue_ip) == (native['dnn'], native['sst'], native['sd'], path['kernel_session']['ip'])]
            if (len(matches) != 1 or evidence_problem(matches[0].evidence, snapshot_revision,
                    'session:'+matches[0].key.ue_id+':'+str(matches[0].key.pdu_session_id)+':'+matches[0].key.generation, now)
                    or not self._receipt_current(receipt, now) or receipt.completeness != 'complete'
                    or path['session_key'] in native_paths):
                raise ActuationBlocked('Native session receipt cannot be joined exactly')
            native_paths[path['session_key']] = path
            session_keys[path['session_key']] = matches[0].key
        return self._capture(snapshot_revision=snapshot_revision, deadline_at=deadline_at, session_keys=session_keys,
            sessions=sessions, native_paths=native_paths, population_frame=population_frame, application_census=application_receipt)

    def _capture(self, *, snapshot_revision, deadline_at, session_keys, sessions, native_paths,
                 population_frame, application_census):
        from copy import deepcopy
        from datetime import datetime, timezone
        from backend.onprem.domain.city.definitions import Issue
        from backend.onprem.domain.city.evidence import Evidence
        from backend.onprem.domain.city.observations import CitySnapshot, CollectionReceipt, FlowBinding
        utc = lambda at: datetime.fromtimestamp(at, timezone.utc)
        city = self.commission.city
        rows, issues, receipts, endpoint_records = [], [], [], []
        start = self.clock()
        def require(value):
            if not value:
                raise ActuationBlocked('Exact native flow ownership/identity unavailable')
        def issue(reason):
            issues.append(Issue('evidence-unavailable', '$.flows', reason))
        observed, expires = start, min(start, deadline_at.timestamp())
        census = deepcopy(application_census)
        try:
            require(type(census) is dict and census.get('schemaVersion') == 'cityverse.application-census/v1'
                    and census.get('nativeComplete') is True and census.get('namespace') == self.namespace
                    and census.get('revision') == snapshot_revision and census.get('evidenceRef'))
            observed, expires = census['observedAt'], self._capture_end(census, deadline_at)
            require(observed <= self.clock() < expires)
            frozen = census['routeCensus']
            require(type(frozen) is dict and frozen == self.registry.journal.observation_census())
            leases = []
            bindings = []
            for record in frozen['service_route_bindings']:
                require(type(record) is list and len(record) == 2)
                binding = json.loads(record[1])
                require(binding['binding_id'] == record[0])
                bindings.append(binding)
            for record in frozen['service_route_flows']:
                require(type(record) is list and len(record) == 3 and type(record[0]) is str and bool(record[0]))
                route = json.loads(record[2])
                require(route['binding_id'] == record[1])
                leases.append((record[0], route))
            require(len({key for key, _ in leases}) == len(leases))
            native_by_uid = {}
            for raw in census['nativeReceipts']:
                require(type(raw) is dict and raw.get('schemaVersion') == 'cityverse.traffic-manager-census/v1'
                        and raw.get('complete') is True and raw.get('namespace') == self.namespace
                        and raw.get('podUid') and raw.get('evidenceRef'))
                require(observed <= raw['observedAt'] <= raw['closedAt'] <= self.clock() < expires)
                native_by_uid.setdefault(raw['podUid'], []).append(raw)
            native = []
            for uid, pair in native_by_uid.items():
                require(len(pair) == 2)
                stable = lambda r: {k: v for k, v in r.items() if k not in {'observedAt', 'closedAt', 'evidenceRef'}}
                require(stable(pair[0]) == stable(pair[1]))
                native.append(pair[1])
            members = {r.proof.supi: r for r in population_frame.evidence}
            current_sessions = {s.key: s for s in sessions}
            seen_flows, endpoints = set(), {}
            server_processes = []
            for manager in native:
                require(type(manager['jobs']) is list and type(manager['processes']) is list)
                if manager['inflightJobs']:
                    issue('Native job transition still in flight')
                active = [j for j in manager['jobs'] if j.get('state') in {'ARMED', 'LISTENING', 'RUNNING'}]
                if any(not any(p.get('jobRef') == j.get('jobRef') for p in manager['processes']) for j in active):
                    issue('Active native job without a correlated process remains unknown')
                for process in manager['processes']:
                    if process.get('mode') == 'server':
                        server_processes.append((manager, process))
                        continue
                    try:
                        require(self.clock() < expires)
                        require(process.get('mode') == 'client' and all(type(process.get(k)) is str
                            and process[k] for k in ('jobRef', 'key', 'roundId', 'generation', 'connectionEpoch',
                                'sourceAddress', 'interface', 'pid', 'startTicks', 'processGroup')))
                        require(process['pid'].isdigit() and int(process['pid']) > 0 and
                                process['startTicks'].isdigit() and int(process['startTicks']) > 0)
                        epoch = hashlib.sha256((':'.join((manager['bootId'], manager['netns'],
                            process['pid'], process['startTicks']))).encode()).hexdigest()
                        require(process['connectionEpoch'] == epoch)
                        jobs = [j for j in manager['jobs'] if j.get('jobRef') == process['jobRef']]
                        require(len(jobs) == 1)
                        job = jobs[0]
                        require(job['role'] == 'client' and job['state'] == 'RUNNING'
                                and job['processGroup'] == process['processGroup']
                                and type(job['generation']) is int and job['generation'] >= 0
                                and process['generation'] == str(job['generation'])
                                and process['roundId'] == job['roundId'])
                        job_bindings = [b for b in job['bindings'] if b['key'] == process['key']]
                        require(len(job_bindings) == 1)
                        binding = job_bindings[0]
                        direction = 'dl' if process.get('reverse') == 'true' else 'ul'
                        require(binding['ueUid'] == manager['podUid'] and binding['ueIp'] == process['sourceAddress']
                                and binding['tun'] == process['interface'] and binding['endpoint'] == process['address']
                                and type(binding['port']) is int and str(binding['port']) == process['port']
                                and binding['direction'] == direction)
                        candidates = []
                        for flow_id, route in leases:
                            native_key = route['session_key']
                            if native_key not in session_keys:
                                continue
                            model = current_sessions[session_keys[native_key]]
                            supi = json.loads(native_key)[1]
                            member = members.get(supi)
                            if (route['round_id'] == job['roundId'] and route['generation'] == job['generation']
                                    and route.get('flow_direction') == direction
                                    and route.get('flow_port', route['port']) == binding['port']
                                    and route['address'] == binding['endpoint']
                                    and route['application_pod_uid'] == binding['receiverUid']
                                    and route['receiver_pod'] == binding['receiverPod']
                                    and member is not None and member.pod_identity[1] == binding['ueUid']
                                    and member.native_snapshot['ueIp'] == binding['ueIp'] == model.ue_ip):
                                candidates.append((flow_id, route, model))
                        require(len(candidates) == 1)
                        flow_id, route, model = candidates[0]
                        require(flow_id not in seen_flows)
                        endpoint = self.registry.endpoint(route['application_instance_id'])
                        require(endpoint.get('owner_id') == route['owner_id'] and bool(route['owner_id']))
                        consumers = [r for r in [*bindings, *(r for _, r in leases)]
                            if r['application_pod_uid'] == endpoint['pod_uid']]
                        require(bool(consumers) and all((r['application_instance_id'], r['owner_id'], r['round_id']) ==
                            (route['application_instance_id'], route['owner_id'], route['round_id']) for r in consumers))
                        require(endpoint.get('scenario_run_id', route['round_id']) == route['round_id'])
                        for source, field in (('pod_uid', 'application_pod_uid'), ('endpoint_id', 'endpoint_id'),
                                ('endpoint_revision', 'endpoint_revision'), ('address', 'address'), ('port', 'port'),
                                ('receiver_pod', 'receiver_pod'), ('receiver_address', 'receiver_address')):
                            require(endpoint.get(source) == route.get(field) and endpoint.get(source) is not None)
                        workload_protocol = endpoint.get('workload_protocol', endpoint.get('protocol'))
                        require(workload_protocol is not None and workload_protocol == route.get('protocol'))
                        require(bool(endpoint['endpoint_revision']) and bool(endpoint['endpoint_id']))
                        path = self.registry.session(route['session_key'], endpoint['address'])
                        captured_path = native_paths[route['session_key']]
                        require(all(path.get(k) == captured_path.get(k) for k in
                            ('session_key', 'upf_target_id', 'upf_epoch', 'pfcp_seid', 'path_revision', 'pod_uid')))
                        require(path['receiver_peer'] == route['receiver_peer'] and path['upf_target_id'] == route['upf_target_id']
                                and path['upf_epoch'] == route['upf_epoch'])
                        if hasattr(self,'_qualified_routes'):
                            # Preserve exactly the same unique accepting binding
                            # for_session would read, from this fenced journal.
                            parents = [b for b in bindings if b['accepting'] and
                                all(b[k]==route[k] for k in ('round_id','generation','session_key'))]
                            if len(parents)==1 and parents[0]['binding_id']==route['binding_id']:
                                self._qualified_routes[flow_id] = self.registry._qualify_route(parents[0],
                                    dict(endpoint,scenario_run_id=route['round_id']),path)
                        observed = min(observed, endpoint['observed_at'], path['observed_at'])
                        expires = self._flow_end(expires, endpoint, path)
                        require(observed <= self.clock() < expires)
                        proof = Evidence('native-iperf-process+exact-service-route', utc(observed), self._proof_until(expires, utc),
                            snapshot_revision, 'flow:' + flow_id, 'complete', (census['evidenceRef'], manager['evidenceRef']))
                        rows.append(FlowBinding(flow_id, model.key, route['round_id'], route['application_instance_id'],
                                                route['endpoint_id'], route['endpoint_revision'], epoch, proof))
                        seen_flows.add(flow_id)
                        endpoints[route['application_pod_uid']] = endpoint
                        endpoint_records.append(dict(deepcopy(endpoint), scenario_run_id=route['round_id'],
                            scenario_binding_source='immutable-route-census', scenario_binding_revision=frozen['revision']))
                    except (ActuationBlocked, KeyError, TypeError, ValueError, OSError):
                        issue('Native client process cannot be joined to one exact current session/endpoint/owner')
            for manager, process in server_processes:
                endpoint = endpoints.get(manager['podUid'])
                if (endpoint is None or process.get('address') != endpoint['receiver_address'] or
                        str(endpoint['port']) != process.get('port')):
                    issue('Unmatched native server process remains a consumer')
            if seen_flows != {key for key, _ in leases}:
                issue('Durable flow leases without exact current native process remain unknown')
            require(frozen == self.registry.journal.observation_census() and self.clock() < expires)
            # Private journal requests/results are used only for the fence;
            # they are not safe provenance payloads for the public city model.
            payload = dict(nativeReceipts=census['nativeReceipts'], endpoints=endpoint_records,
                journalRevision=census.get('journalRevision'), evidenceRef=census['evidenceRef'],
                revision=census['revision'], observedAt=census['observedAt'], expiresAt=census['expiresAt'])
            encoded = json.dumps(payload, sort_keys=True, separators=(',', ':'), allow_nan=False)
            receipts.append(CollectionReceipt('native-flow-binding-census', census['evidenceRef'], 'city',
                utc(observed), self._proof_until(expires, utc), 'complete' if not issues else 'partial', (census['evidenceRef'],), encoded))
        except (ActuationBlocked, KeyError, TypeError, ValueError, OSError):
            rows = None
            issue('Complete scoped native application/route census unavailable')
        proof = Evidence('native-flow-fact-capture', utc(observed), self._proof_until(expires, utc), snapshot_revision, 'city',
            'partial' if issues else 'complete', tuple(ref for r in receipts for ref in r.evidence_refs))
        return CitySnapshot(city.definition.city_id, city.config_revision, snapshot_revision, 'city', proof,
            flows=tuple(rows) if rows is not None else None, collection_receipts=tuple(receipts), collection_issues=tuple(issues))


class _CurrentCityFlowFactReader(CityFlowFactReader):
    def _receipt_current(self, receipt, now):
        from backend.onprem.domain.city.observations import current_receipt_problem
        return current_receipt_problem(receipt, now) is None

    def _capture_end(self, census, deadline):
        stamp = census.get('observedAt')
        if type(stamp) not in (int, float) or not math.isfinite(stamp) or stamp > self.clock():
            raise ActuationBlocked('Current native application census clock invalid')
        return deadline.timestamp()  # Internal operation bound, never a data expiry.

    def _flow_end(self, expires, endpoint, path):
        return expires

    def _proof_until(self, expires, utc):
        return None
