import json
import math
import time
from copy import deepcopy
from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.runtime.sources.services import CurrentSessionCapture, _current_population
from backend.onprem.runtime.sources.native_session_reader import (
    NativeServiceSessionReader,
    _CurrentNativeServiceSessionReader,
    _native_session_facts,
    _session_read_failure,
    _stamp,
)


def candidate_gnb_paths(policy):
    """Expand the shared UPF/N6 probe into independently bound N3 peer probes."""
    primary = {k: policy[k] for k in ('gnbId', 'gnbPodName', 'gnbContainer', 'gnbN3Interface')}
    yield dict(primary, probe=policy['probe'])
    for extra in policy.get('additionalGnbPaths', ()):
        probe = dict(policy['probe'], peers=dict(policy['probe']['peers'], n3=extra['n3Peer']))
        yield dict(extra, probe=probe)


def _focus_serving_gnb_path(policy, population_frame):
    """Narrow only the per-UE admission probe to its corroborated serving cell."""
    members = [member for member in population_frame.evidence
               if member.proof.supi == population_frame.focused_supi]
    if len(members) != 1:
        raise ActuationBlocked('Exact resident membership required for PDU admission')
    routes = [route for route in candidate_gnb_paths(policy)
              if route['gnbId'] == members[0].serving_gnb_id]
    if len(routes) != 1:
        raise ActuationBlocked('Exact commissioned serving gNB path required for PDU admission')
    policy.update({key: routes[0][key] for key in
                   ('gnbId', 'gnbPodName', 'gnbContainer', 'gnbN3Interface', 'probe')})
    policy.pop('additionalGnbPaths', None)


class CitySessionFactReader:
    """Project native sessions; optional commissioned background IP diagnostics.

    Source IDs are explicitly mapped to this capture's observed instance IDs.
    Pod incarnation and protocol epochs are distinct and both are retained.
    A partial/missing census cannot become an empty session/flow census.
    """
    def __init__(self, *, commission, session_reader, source_instance_ids, network_scope, clock=time.time,
                 candidate_observation=None, upf_control=None, registration_config=None, dynamic_targets=False):
        if type(session_reader) is not NativeServiceSessionReader:
            raise ValueError('Native installed-session reader required')
        self.commission, self.paths = commission, session_reader
        self.instances, self.clock = deepcopy(source_instance_ids), clock
        if type(network_scope) is not str or not network_scope.strip():
            raise ValueError('Explicit native network scope required')
        self.network_scope = network_scope
        self.candidate_observation = deepcopy(candidate_observation)
        self.upf_control = upf_control
        self.registration_config = registration_config
        self.dynamic_targets = dynamic_targets
        if (set(self.instances) != {'smf', 'upf', 'gnb'}
                or any(type(rows) is not dict or not rows or any(type(k) is not str or not k
                    or type(v) is not str or not v for k, v in rows.items()) for rows in self.instances.values())):
            raise ValueError('Explicit native source to city instance mappings required')

    def _candidates(self, snapshot, frame, deadline_at):
        """Background-only commissioned IP diagnostics; never UE/application traffic.

        Policy session caps are ceilings, not measured hardware capacity. Current
        headroom subtracts the complete active/in-flight native session census.
        N3/N6 diagnostics need no PDU or application server; they do not certify
        a later UE flow. Query services only read the resulting immutable facts.
        """
        from datetime import datetime, timezone
        from uuid import UUID
        from backend.onprem.domain.city.candidate_facts import NfCapability, PfcpAssociation, ConnectivityFact
        from backend.onprem.domain.city.definitions import Issue
        from backend.onprem.domain.city.evidence import Evidence
        from backend.onprem.domain.city.observations import CollectionReceipt
        from backend.onprem.core.struct_digest import digest
        from backend.onprem.runtime.resources.upf_control import NativeSmfUpfClient, KubectlUpfPathProbe
        from backend.onprem.runtime.sources.policy_candidates import _native_epoch
        from backend.onprem.domain.intents.infrastructure import digest as native_digest
        from backend.onprem.core.errors import EvidenceUnavailable
        import msgspec
        if self.candidate_observation is None:
            return {}, (), ()
        if type(self.upf_control) is not NativeSmfUpfClient:
            raise ActuationBlocked('Native candidate SMF source not commissioned')
        utc = lambda stamp: datetime.fromtimestamp(stamp, timezone.utc)
        capabilities, associations, links, receipts, issues = [], [], [], [], []
        updated_nfs, updated_gnbs = {}, {}
        nfs = {n.instance_id: n for n in snapshot.nf_instances or ()}
        gnbs = {g.instance_id: g for g in snapshot.gnb_instances or ()}
        services = self.commission.city.profile(self.commission.city.definition.service_catalog_ref, 'services').services
        def require(ok):
            if not ok:
                raise ActuationBlocked('Candidate source identity, completeness or freshness differs')
        def fresh(value):
            require(self._source_stamp(value) and utc(self.clock()) < deadline_at)
        def pod_identity(pod, container):
            rows = [c for c in pod.get('status', {}).get('containerStatuses', ()) if c.get('name') == container]
            require(len(rows) == 1 and rows[0].get('containerID') and type(rows[0].get('restartCount')) is int
                    and rows[0].get('state', {}).get('running', {}).get('startedAt')
                    and not pod.get('metadata', {}).get('deletionTimestamp'))
            return pod['metadata']['uid'], rows[0]['containerID'], rows[0]['restartCount'], rows[0]['state']['running']['startedAt']
        def source(role, native, uid):
            item = (gnbs if role == 'gnb' else nfs).get(self.instances[role].get(native))
            require(item is not None and uid in item.pod_uids and bool(item.incarnation)
                    and (role == 'gnb' or item.nf_type.upper() == role.upper()))
            require(self._instance_problem(item.evidence, snapshot.snapshot_revision,
                ('gnb:' if role == 'gnb' else 'nf:')+item.instance_id, utc(self.clock())) is None)
            return item
        def stable(value):
            result = {k: v for k, v in value.items() if k != 'observed_at'}
            result['sessions'] = [_native_session_facts(row) for row in value['sessions']]
            return result
        def epoch(pod):
            return native_digest(dict(podUid=pod['metadata']['uid'], containerEpoch=_native_epoch(pod)))
        def registration_pod(target, sources):
            args=('get','pod',target.pod_name,'-o','json')
            try:
                pod=self.paths.client.call(*args)
            except ActuationBlocked as error:
                # A one-off bounded GET failure returned no Pod evidence. The
                # original population's two independent UID/epoch reads still
                # have to join the fresh named Pod response below.
                if str(error)!='Bounded Kubernetes request failed' or utc(self.clock())>=deadline_at:
                    raise
                pod=self.paths.client.call(*args)
            from backend.onprem.domain.evidence.registration import registration_source_identity
            identity = registration_source_identity(pod,target,namespace=self.registration_config.namespace)
            require(all(identity == r.pod_identity for r in sources))
            return pod
        def station_path(route, spec, kernel):
            station_id = route['gnbId']
            sources = [r for r in frame.source_receipts if r.target_id == station_id
                       and r.source == 'free-ran-ue:api/gnb/info']
            require(len(sources) == 2 and len({r.pod_identity for r in sources}) == 1)
            station = source('gnb', station_id, sources[0].pod_identity[0])
            target = next(t for t in self.registration_config.gnb_targets if t.logical_id == station_id)
            pod = registration_pod(target, sources)
            identity = pod_identity(pod, route['gnbContainer'])
            require(identity[0] in station.pod_uids and epoch(pod) == station.incarnation)
            addresses = json.loads(self.paths._run(route['gnbPodName'], route['gnbContainer'],
                'ip', '-j', '-4', 'address', 'show', 'dev', route['gnbN3Interface']))
            require(route['probe']['peers']['n3'] in {r.get('local') for a in addresses
                for r in a.get('addr_info', ()) if r.get('family') == 'inet'})
            probe = KubectlUpfPathProbe(self.paths.client, {spec['pod_name']:route['probe']}, clock=self.clock)
            path = probe.read(spec['pod_name'], spec['pod_uid'], kernel['epoch'])
            fresh(path['observed_at'])
            require(path.get('verified') is True and path.get('pod_uid') == spec['pod_uid']
                    and path.get('upf_epoch') == kernel['epoch'])
            return station, target, sources, dict(gnbId=station_id, gnbIdentity=identity, path=path)
        pdu_target = getattr(self, '_pdu_target', None)
        for target, policy in self.candidate_observation['targets'].items():
            if pdu_target is not None and target != pdu_target:
                continue
            try:
                require(utc(self.clock()) < deadline_at and frame.complete)
                spec = self.paths.targets[target]
                upf = source('upf', target, spec['pod_uid'])
                smf_sources = [r for r in frame.source_receipts if r.target_id == policy['smfId']
                               and r.source == 'cityverse.smf-oam/v2:all-contexts']
                require(len(smf_sources) == 2 and len({r.pod_identity for r in smf_sources}) == 1)
                smf = source('smf', policy['smfId'], smf_sources[0].pod_identity[0])
                require(self.registration_config is not None)
                smf_target = next((t for t in self.registration_config.smfs if t.logical_id == policy['smfId']), None)
                require(smf_target is not None and smf_target.pod_name is not None)
                smf_pod = registration_pod(smf_target, smf_sources)
                require(epoch(smf_pod) == smf.incarnation)
                opening = self.upf_control.read(target)
                fresh(opening.get('observed_at'))
                require(opening.get('source') == 'native-smf-upf/v1' and opening.get('complete') is True
                    and opening.get('network_scope') == self.network_scope and opening.get('target_id') == target
                    and opening.get('target_upf_id') == spec['native_upf_id'] and opening.get('registered') is True
                    and type(opening.get('accepting')) is bool and type(opening.get('pfcp_associated')) is bool
                    and type(opening.get('census_revision')) is int
                    and all(UUID(opening['smf_boot_epoch']).hex == r.process_incarnation for r in smf_sources))
                active, pending = opening.get('active_session_keys'), opening.get('inflight_session_keys')
                require(type(active) is list and type(pending) is list
                    and all(type(k) is str and k for k in active+pending)
                    and len(set(active)) == len(active) and len(set(pending)) == len(pending)
                    and type(opening.get('sessions')) is list
                    and {s['session_key'] for s in opening['sessions']} == set(active))
                require(opening.get('services_complete') is True and type(opening.get('services')) is list)
                advertised = set()
                for service in opening['services']:
                    require(type(service) is dict and set(service) == {'sst', 'sd', 'dnn'}
                        and type(service['sst']) is int and type(service['sd']) is str and type(service['dnn']) is str)
                    advertised.add((service['sst'], service['sd'].lower() or None, service['dnn']))
                supported = tuple(sorted(s.id for s in services
                    if (s.sst, s.sd.lower() if s.sd else None, s.dnn) in advertised))
                kernel = self.paths._kernel(target, spec['pod_uid'])
                fresh(kernel['observedAt'])
                upf_pod = self.paths.client.call('get', 'pod', spec['pod_name'], '-o', 'json')
                upf_identity = pod_identity(upf_pod, spec['container'])
                require(upf_identity[0] == spec['pod_uid'] and epoch(upf_pod) == upf.incarnation)
                paths = []
                for route in candidate_gnb_paths(policy):
                    try:
                        paths.append(station_path(route, spec, kernel))
                    except (ActuationBlocked, EvidenceUnavailable, KeyError, TypeError, ValueError, OSError) as error:
                        _session_read_failure('gnb_candidate', error)
                        issues.append(Issue('evidence-unavailable', '$.connectivity',
                                      'Native N3 path unavailable: '+route['gnbId']+' to '+target))
                require(bool(paths))
                closing = self.upf_control.read(target)
                fresh(closing.get('observed_at'))
                for state in (opening, closing):
                    for session in state['sessions']:
                        if 'observed_at' in session:
                            fresh(session['observed_at'])
                final_kernel = self.paths._kernel(target, spec['pod_uid'])
                fresh(final_kernel['observedAt'])
                final_upf_pod = self.paths.client.call('get', 'pod', spec['pod_name'], '-o', 'json')
                require(stable(opening) == stable(closing) and final_kernel['epoch'] == kernel['epoch']
                    and upf_identity == pod_identity(final_upf_pod, spec['container'])
                    and epoch(final_upf_pod) == upf.incarnation
                    and epoch(registration_pod(smf_target, smf_sources)) == smf.incarnation)
                for station, station_target, sources, _ in paths:
                    require(epoch(registration_pod(station_target, sources)) == station.incarnation)
                instances = (upf, smf, *(p[0] for p in paths))
                observed = min(frame.observed_at, _stamp(opening['observed_at']), _stamp(kernel['observedAt']),
                    *(p[3]['path']['observed_at'] for p in paths),
                    *(item.evidence.observed_at.timestamp() for item in instances))
                until = self._candidate_until(frame, observed, deadline_at, instances)
                require(self._interval_valid(observed, until))
                payload = dict(native=opening, kernelEpoch=kernel['epoch'], upfIdentity=upf_identity,
                    gnbPaths=[p[3] for p in paths], policy=policy,
                    serviceBasis='smf-runtime-service-selection-configuration-not-pfcp-negotiated-capability',
                    capacityBasis='operator-session-ceiling-minus-native-active-and-inflight')
                ref = digest(payload)
                receipts.append(CollectionReceipt('native-candidate-observation/v1', str(opening['census_revision']),
                    'city', utc(observed), utc(until) if until is not None else None,
                    'complete', (ref,), json.dumps(payload, sort_keys=True)))
                def proof(scope):
                    return Evidence('native-candidate-observation/v1', utc(observed), utc(until) if until is not None else None,
                        snapshot.snapshot_revision, scope, 'complete', (ref,))
                available = max(0, policy['sessionLimit']-len(set(active+pending))) if opening['accepting'] else 0
                capabilities.append(NfCapability(upf.instance_id, upf.incarnation, supported, (), available,
                    proof('capability:'+upf.instance_id)))
                associated = opening['pfcp_associated']
                # Target admission/headroom are explicit SMF selection policy,
                # not Pod readiness. Peer health proves responsive protocol
                # endpoints only; unknown global peer admission/caps stay unknown.
                updated_nfs[upf.instance_id] = msgspec.structs.replace(upf,
                    state=msgspec.structs.replace(upf.state, health='healthy' if associated else 'unhealthy',
                        admission='accepting' if opening['accepting'] else 'closed',
                        capacity='available' if available > 0 else 'exhausted'), evidence=proof('nf:'+upf.instance_id))
                updated_nfs[smf.instance_id] = msgspec.structs.replace(smf,
                    state=msgspec.structs.replace(smf.state, health='healthy'), evidence=proof('nf:'+smf.instance_id))
                for station, _, _, _ in paths:
                    updated_gnbs[station.instance_id] = msgspec.structs.replace(station,
                        state=msgspec.structs.replace(station.state, health='healthy'), evidence=proof('gnb:'+station.instance_id))
                    left, right = 'gnb:'+station.instance_id, 'nf:'+upf.instance_id
                    links.append(ConnectivityFact(left, right, 'N3', True, proof(f'link:{left}:{right}:N3')))
                associations.append(PfcpAssociation(upf.instance_id, upf.incarnation, smf.instance_id,
                    smf.incarnation, associated, proof(f'pfcp:{upf.instance_id}:{smf.instance_id}')))
                for left, right, interface, reachable in (
                    ('nf:'+smf.instance_id, 'nf:'+upf.instance_id, 'N4', associated),
                    ('nf:'+upf.instance_id, 'dn:'+policy['dataNetworkId'], 'N6', True)):
                    links.append(ConnectivityFact(left, right, interface, reachable,
                        proof(f'link:{left}:{right}:{interface}')))
            except (ActuationBlocked, EvidenceUnavailable, KeyError, TypeError, ValueError, OSError) as error:
                _session_read_failure('upf_candidate', error)
                issues.append(Issue('evidence-unavailable', '$.nf_capabilities',
                    'Native candidate source, path diagnostics or producer fence unavailable: '+target))
        fields = dict(nf_capabilities=tuple(capabilities), pfcp_associations=tuple(associations), connectivity=tuple(links))
        if updated_nfs:
            fields['nf_instances'] = tuple(updated_nfs.get(n.instance_id, n) for n in snapshot.nf_instances)
        if updated_gnbs:
            fields['gnb_instances'] = tuple(updated_gnbs.get(g.instance_id, g) for g in snapshot.gnb_instances)
        return fields, tuple(receipts), tuple(issues)

    def capture(self, *, snapshot_revision, deadline_at, population_frame, instance_snapshot):
        result, _ = self.capture_scoped(snapshot_revision=snapshot_revision, deadline_at=deadline_at,
            population_frame=population_frame, instance_snapshot=instance_snapshot)
        return result

    def capture_current(self, *, snapshot_revision, deadline_at, population_frame,
                        instance_snapshot, closing_reader, run_identity):
        """Close an operation's real sources before publishing a no-TTL snapshot.

        closing_reader is the commissioned collector's read-only population and
        instance port, not configuration data or a model assertion. It must
        return (population_frame, instance_snapshot) from a new native read.
        """
        if not callable(closing_reader):
            raise ActuationBlocked('Current session closing source required')
        from backend.onprem.runtime.scenarios.engine import NativeDeadline, deadline_scope
        with deadline_scope(NativeDeadline.at(deadline_at.timestamp(), clock=self.clock)):
            return self._capture_current(snapshot_revision=snapshot_revision, deadline_at=deadline_at,
                population_frame=population_frame, instance_snapshot=instance_snapshot,
                closing_reader=closing_reader, run_identity=run_identity)

    def _capture_current(self, *, snapshot_revision, deadline_at, population_frame,
                         instance_snapshot, closing_reader, run_identity):
        scope = CurrentSessionCapture._begin(self, snapshot_revision, deadline_at,
            population_frame, instance_snapshot, closing_reader, run_identity)
        current = _CurrentCitySessionFactReader(commission=self.commission,
            session_reader=self.paths, source_instance_ids=self.instances,
            network_scope=self.network_scope, clock=self.clock,
            candidate_observation=self.candidate_observation, upf_control=self.upf_control,
            registration_config=self.registration_config, dynamic_targets=self.dynamic_targets)
        current.gnb_topology_reader = getattr(self, 'gnb_topology_reader', None)
        current._pdu_target = getattr(self, '_pdu_target', None)
        resolved = current.resolve_for_capture(snapshot_revision=snapshot_revision,
            deadline_at=deadline_at, population_frame=population_frame,
            instance_snapshot=instance_snapshot)
        current = resolved
        current.paths = _CurrentNativeServiceSessionReader.from_reader(resolved.paths)
        expected_keys = [json.dumps([self.network_scope, row['Supi'], int(row['PDUSessionID']),
                                    row['SmContextRef']], separators=(',', ':'))
                         for _, _, row in population_frame.contexts]
        if len(set(expected_keys)) != len(expected_keys):
            raise ActuationBlocked('Duplicate current SMF session identity')
        current.paths.expected_session_keys = set(expected_keys)
        native_opening = current.paths.read_current_inventory(self.network_scope)
        result = current._capture(snapshot_revision=snapshot_revision, deadline_at=deadline_at,
            population_frame=population_frame, instance_snapshot=instance_snapshot)
        if result.evidence.completeness != 'complete' or result.collection_issues:
            raise ActuationBlocked('Complete current session source closure required')
        native_closing = current.paths.read_current_inventory(self.network_scope)
        if current.paths.stable(native_opening) != current.paths.stable(native_closing):
            raise ActuationBlocked('Current native session universe changed across capture')
        current.paths.source_cuts.append(dict(inventory=(native_opening, native_closing)))
        return scope._finish(result, current.paths.source_cuts, current.paths.recheck_sources, current.paths, current)

    def _population_valid(self, frame):
        from backend.onprem.domain.evidence.registration import RegistrationPopulationEvidence
        return type(frame) is RegistrationPopulationEvidence

    def _source_stamp(self, value):
        return 0 <= self.clock() - _stamp(value) <= self.paths.maximum_age

    def _candidate_until(self, frame, observed, deadline, items):
        return min(observed+self.paths.maximum_age, deadline.timestamp(),
                   *(item.evidence.valid_until.timestamp() for item in items))

    def _resolved_type(self):
        return CitySessionFactReader

    def _population_until(self, frame):
        return None

    def _interval_valid(self, observed, until):
        return (type(observed) in (int, float) and math.isfinite(observed)
                and observed <= self.clock() and (until is None or self.clock() < until))

    def _registration_ready(self, member):
        return member.proof.readiness(member.native_snapshot, now=self.clock())['registrationReady']

    def _instance_problem(self, proof, revision, scope, now):
        from backend.onprem.domain.city.evidence import evidence_problem
        return evidence_problem(proof, revision, scope, now)

    def _path_until(self, frame, path, deadline):
        return min(path['valid_until'], deadline.timestamp())

    def _overall_until(self, receipts, deadline):
        return min([deadline, *(r.valid_until for r in receipts if r.valid_until is not None)])

    def capture_scoped(self, *, snapshot_revision, deadline_at, population_frame, instance_snapshot):
        """Return facts and the same capture's isolated exact native path reader.

        Flow readback must use these pins, not resolve a second current target or
        mutate the long-lived source shared by concurrent captures/operations.
        """
        resolved = self.resolve_for_capture(snapshot_revision=snapshot_revision, deadline_at=deadline_at,
            population_frame=population_frame, instance_snapshot=instance_snapshot)
        result = resolved._capture(snapshot_revision=snapshot_revision, deadline_at=deadline_at,
            population_frame=population_frame, instance_snapshot=instance_snapshot)
        if self.dynamic_targets and any(i.field_path == '$.nf_capabilities' for i in result.collection_issues):
            import msgspec
            result = msgspec.structs.replace(result, sessions=None)
        return result, resolved.paths

    def resolve_for_capture(self, *, snapshot_revision, deadline_at, population_frame, instance_snapshot):
        """Read-only exact physical resolver shared by capture and native admission.

        Returns an independently bound reader; never mutates this source object.
        A returned target is identity evidence, not permission to send a command.
        """
        if not self.dynamic_targets:
            return self
        # The collector's instance census already verified dispatched deployment
        # owner chains. Resolve exact physical UIDs, never a template Pod name.
        from dataclasses import replace
        from backend.onprem.runtime.resources.upf_control import KubectlUpfReadback
        from backend.onprem.runtime.sources.policy_candidates import _native_epoch
        from backend.onprem.domain.intents.infrastructure import digest as native_digest
        from datetime import datetime, timezone
        from backend.onprem.runtime.scenarios.engine import remaining_timeout
        now = datetime.fromtimestamp(self.clock(), timezone.utc)
        if (now >= deadline_at or instance_snapshot.snapshot_revision != snapshot_revision
                or instance_snapshot.city_id != self.commission.city.definition.city_id
                or instance_snapshot.config_revision != self.commission.city.config_revision
                or instance_snapshot.scope != 'city'):
            raise ActuationBlocked('Dynamic source capture deadline or revision differs')
        remaining_timeout(max(0.000001, deadline_at.timestamp()-self.clock()))
        census = self.paths.client.call('get', 'pods', '-o', 'json')
        if (type(census.get('items')) is not list or census.get('metadata', {}).get('continue')
                or census.get('metadata', {}).get('remainingItemCount', 0) != 0):
            raise ActuationBlocked('Complete exact dynamic Pod census required')
        pods = census['items']
        instances = deepcopy(self.instances)
        topology_reader = getattr(self, 'gnb_topology_reader', None)
        topology = topology_reader() if topology_reader else None
        dynamic_gnbs = topology.observed(census) if topology else {}
        for site, (cell, _) in dynamic_gnbs.items():
            instances['gnb'][site] = cell['workload']
        def observed(role, target):
            rows = instance_snapshot.gnb_instances if role == 'gnb' else instance_snapshot.nf_instances
            matches = [n for n in rows or () if n.instance_id == instances[role][target]]
            if len(matches) != 1 or len(matches[0].pod_uids) != 1:
                raise ActuationBlocked('Unique owner-fenced native source required')
            row = matches[0]
            scope = ('gnb:' if role == 'gnb' else 'nf:')+row.instance_id
            found = [p for p in pods if p.get('metadata', {}).get('uid') == row.pod_uids[0]]
            if (len(found) != 1 or self._instance_problem(row.evidence, snapshot_revision, scope, now) is not None
                    or found[0]['metadata'].get('namespace') != self.paths.client.namespace
                    or not found[0]['metadata'].get('name') or found[0]['metadata'].get('deletionTimestamp')
                    or native_digest(dict(podUid=row.pod_uids[0], containerEpoch=_native_epoch(found[0]))) != row.incarnation):
                raise ActuationBlocked('Dynamic native Pod incarnation differs')
            return row, found[0]
        targets, pins = {}, {}
        pdu_target = getattr(self, '_pdu_target', None)
        for target, spec in self.paths.targets.items():
            if pdu_target is not None and target != pdu_target:
                continue
            row, pod = observed('upf', target)
            control = self.upf_control.read(target)
            policy = self.candidate_observation['targets'][target]
            if (control.get('source') != 'native-smf-upf/v1' or control.get('complete') is not True
                    or control.get('registered') is not True or control.get('target_id') != target
                    or control.get('network_scope') != self.network_scope
                    or type(control.get('target_upf_id')) is not str or not control['target_upf_id']
                    or control.get('node_ip') != policy['probe']['interfaces']['n4']
                    or not self._source_stamp(control.get('observed_at'))):
                raise ActuationBlocked('Dynamic SMF target cannot be joined to commissioned N4 endpoint')
            targets[target] = dict(spec, pod_name=pod['metadata']['name'], pod_uid=row.pod_uids[0],
                                   native_upf_id=control['target_upf_id'])
            pins[target] = {k: targets[target][k] for k in ('pod_name', 'pod_uid')}
        def resolve(target):
            _, pod = observed(target.role, target.logical_id)
            if target.role == 'gnb' and target.read_container is None:
                # The population producer includes the commissioned reader sidecar
                # in its source identity. Reconstruct that same tuple before the
                # full receipt comparison in registration_pod().
                receipts = [r for r in population_frame.source_receipts if r.target_id == target.logical_id]
                if receipts and all(isinstance(r.pod_identity[-1], tuple) for r in receipts):
                    readers = [c for c in pod['spec']['containers'] if c['name'] == 'gnb-evidence']
                    if len(readers) != 1:
                        raise ActuationBlocked('Observed gNB reader container unavailable')
                    target = replace(target, read_container=readers[0]['name'], read_image=readers[0]['image'])
            return replace(target, pod_name=pod['metadata']['name'])
        config = replace(self.registration_config, gnb=resolve(self.registration_config.gnb),
            additional_gnbs=tuple(replace(row, target=resolve(row.target)) for row in self.registration_config.additional_gnbs),
            smfs=tuple(resolve(t) for t in self.registration_config.smfs))
        if dynamic_gnbs:
            config = topology.evidence_config(config, census)
        policy = deepcopy(self.candidate_observation)
        if pdu_target is not None:
            policy['targets'] = {pdu_target: policy['targets'][pdu_target]}
        gnb_pods = {t.logical_id: t.pod_name for t in config.gnb_targets}
        for value in policy['targets'].values():
            value['gnbPodName'] = gnb_pods[value['gnbId']]
            for extra in value.get('additionalGnbPaths', ()):
                extra['gnbPodName'] = gnb_pods[extra['gnbId']]
            for site, (cell, _) in dynamic_gnbs.items():
                row, pod = observed('gnb', site)
                if row.gnb_id != site or row.native_identity != cell['workload']:
                    raise ActuationBlocked('Managed gNB scope differs from the admission census')
                value.setdefault('additionalGnbPaths', []).append(dict(gnbId=site,
                    gnbPodName=pod['metadata']['name'], gnbContainer=cell['workload'], gnbN3Interface='n3',
                    n3Peer=self.commission.compiled['bootstrap']['upf']['n3Subnet'] + '.' + str(cell['n3Host'])))
            if pdu_target is not None and population_frame.focused_supi is not None:
                _focus_serving_gnb_path(value, population_frame)
        path = NativeServiceSessionReader(self.paths.api, KubectlUpfReadback(self.paths.client, pinned_pods=pins),
            self.paths.client, targets, clock=self.clock, maximum_age=self.paths.maximum_age)
        resolved = self._resolved_type()(commission=self.commission, session_reader=path,
            source_instance_ids=instances, network_scope=self.network_scope, clock=self.clock,
            candidate_observation=policy, upf_control=self.upf_control, registration_config=config)
        return resolved

    def _capture(self, *, snapshot_revision, deadline_at, population_frame, instance_snapshot):
        from dataclasses import asdict
        from datetime import datetime, timezone
        import hashlib
        import msgspec
        from uuid import UUID
        from backend.onprem.domain.city.definitions import Issue
        from backend.onprem.domain.city.evidence import Evidence
        from backend.onprem.domain.city.observations import CitySnapshot, CollectionReceipt, SessionObservation, UpfHop
        from backend.onprem.domain.city.definitions import SessionKey

        utc = lambda stamp: datetime.fromtimestamp(stamp, timezone.utc)
        now = utc(self.clock())
        city = self.commission.city
        expected = (city.definition.city_id, city.config_revision, snapshot_revision, 'city')
        def require(condition, reason):
            if not condition:
                raise ActuationBlocked(reason)
        require(type(instance_snapshot) is CitySnapshot, 'Current observed instances required')
        instance_snapshot = msgspec.convert(msgspec.to_builtins(instance_snapshot), type=CitySnapshot, strict=True)
        require((instance_snapshot.city_id, instance_snapshot.config_revision, instance_snapshot.snapshot_revision,
                 instance_snapshot.scope) == expected, 'Instance snapshot scope differs')
        require(deadline_at.tzinfo is not None and now < deadline_at, 'Session capture deadline expired')
        require(self._population_valid(population_frame), 'Full native population frame required')
        frame = deepcopy(population_frame)
        require(frame.contexts is not None and type(frame.total_smf_contexts) is int
                and frame.total_smf_contexts == len(frame.contexts), 'Full SMF context projection unavailable')
        require(self._interval_valid(frame.observed_at, self._population_until(frame)), 'Population evidence expired')
        require({supi for _, supi in frame.bindings} == {b.supi for b in self.commission.bindings}
                and len(frame.bindings) == len(self.commission.bindings), 'Population scope differs')
        identities = {b.supi: b.ue_id for b in self.commission.bindings}
        services = city.profile(city.definition.service_catalog_ref, 'services').services
        nfs = {n.instance_id: n for n in instance_snapshot.nf_instances or ()}
        gnbs = {g.instance_id: g for g in instance_snapshot.gnb_instances or ()}
        require(len(nfs) == len(instance_snapshot.nf_instances or ()) and
                len(gnbs) == len(instance_snapshot.gnb_instances or ()), 'Duplicate observed instance identity')
        members = {r.proof.supi: r for r in frame.evidence}
        require(len(members) == len(frame.evidence), 'Duplicate native population identity')
        issues, rows = [], []
        def issue(field, reason):
            issues.append(Issue('evidence-unavailable', '$.' + field, reason))
        def receipt(source, revision, observed, until, payload):
            encoded = json.dumps(payload, sort_keys=True, separators=(',', ':'), allow_nan=False)
            ref = 'sha256:' + hashlib.sha256(encoded.encode()).hexdigest()
            return CollectionReceipt(source, revision, 'city', utc(observed),
                utc(until) if until is not None else None, 'complete', (ref,), encoded)
        receipts = [receipt('native-population', frame.revision, frame.observed_at, self._population_until(frame), asdict(frame))]
        if not frame.complete:
            issue('sessions', 'Population incomplete; unobserved sessions remain unknown')
        def source_instance(role, native_id, pod_uid):
            instance_id = self.instances[role].get(native_id)
            item = (gnbs if role == 'gnb' else nfs).get(instance_id)
            require(item is not None and (role == 'gnb' or item.nf_type.upper() == role.upper()),
                    'Native source has no exact observed city instance')
            require(pod_uid in getattr(item, 'pod_uids', ()) and bool(item.incarnation),
                    'Native source Pod incarnation differs from city instance')
            require(self._instance_problem(item.evidence, snapshot_revision,
                    ('gnb:' if role == 'gnb' else 'nf:') + item.instance_id, now) is None,
                    'Observed instance evidence unavailable')
            return item
        seen = set()
        for smf_id, boot, context in frame.contexts:
            if frame.focused_supi is not None and context.get('Supi') != frame.focused_supi:
                continue
            try:
                require(utc(self.clock()) < deadline_at, 'Session capture deadline expired')
                supi, pdu, ref = context['Supi'], int(context['PDUSessionID']), context['SmContextRef']
                require((supi, pdu) not in seen, 'Duplicate SMF session identity')
                seen.add((supi, pdu))
                require(supi in identities and supi in members, 'Native session UE is unbound or registration unknown')
                smf_sources = [r for r in frame.source_receipts if r.target_id == smf_id
                               and r.source == 'cityverse.smf-oam/v2:all-contexts']
                require(len(smf_sources) == 2 and all(r.process_incarnation == boot for r in smf_sources),
                        'Complete SMF source epoch fence required')
                smf = source_instance('smf', smf_id, smf_sources[0].pod_identity[0])
                member = members[supi]
                require(self._registration_ready(member),
                        'UE registration is not currently corroborated')
                resident = member.native_snapshot
                resident_contexts = [r for _, _, r in frame.contexts if r['Supi'] == supi]
                require(resident.get('maximumSessions') == 1 and len(resident_contexts) == 1
                        and resident.get('sessionState') == 'active'
                        and (resident.get('dnn'), resident.get('sst'), resident.get('sd'), resident.get('ueIp')) ==
                            (context['Dnn'], int(context['Sst']), context['Sd'], context['PDUAddress']),
                        'Resident native single-session state differs from SMF context')
                ran_sources = [r for r in frame.source_receipts if r.target_id == member.serving_gnb_id
                               and r.source == 'free-ran-ue:api/gnb/info']
                require(len(ran_sources) == 2, 'Native serving gNB fence unavailable')
                gnb = source_instance('gnb', member.serving_gnb_id, ran_sources[0].pod_identity[0])
                require(context['UpCnxState'] == 'ACTIVATED', 'Inactive or unknown PDU path is not projected as active')
                service = [s for s in services if (s.sst, s.sd, s.dnn) ==
                           (int(context['Sst']), context['Sd'] or None, context['Dnn'])]
                require(len(service) == 1, 'Session slice/DNN classification ambiguous or unconfigured')
                # Existing session API keys use the native SMContextRef, never IP.
                key = json.dumps([self.network_scope, supi, pdu, ref], separators=(',', ':'))
                path = self.paths(key)
                native = path['native_session']
                require(native.get('networkScope') == self.network_scope and native.get('establishedEpoch') == ref,
                        'Native session scope or generation differs')
                require((native['supi'], int(native['sessionId']), native['smContextRef'], native['dnn'],
                         int(native['sst']), native['sd']) ==
                        (supi, pdu, ref, context['Dnn'], int(context['Sst']), context['Sd']),
                        'Full SMF context differs from installed path')
                require(UUID(path['smf_boot_epoch']).hex == boot and path['session_key'] == key,
                        'Installed path belongs to another SMF/session incarnation')
                require(path['kernel_session']['ip'] == context['PDUAddress'], 'SMF and installed UE address differ')
                upf = source_instance('upf', path['upf_target_id'], path['pod_uid'])
                require(path['upf_epoch'] == native['upfEpoch'] and path['pdr_far_verified'] is True,
                        'Installed UPF epoch differs')
                observed = min(frame.observed_at, path['observed_at'])
                until = self._path_until(frame, path, deadline_at)
                require(self._interval_valid(observed, until), 'Installed path observation expired')
                current_receipt = receipt(path['source'], path['path_revision'], observed, until, path)
                receipts.append(current_receipt)
                generation = json.dumps([smf_id, boot, ref], separators=(',', ':'))
                model_key = SessionKey(identities[supi], pdu, generation)
                proof = Evidence('native-smf+installed-pfcp', utc(observed), utc(until) if until is not None else None, snapshot_revision,
                    f'session:{model_key.ue_id}:{pdu}:{generation}', 'complete', current_receipt.evidence_refs)
                rows.append(SessionObservation(model_key, service[0].id, service[0].sst, service[0].sd,
                    service[0].dnn, smf.instance_id, smf.incarnation, gnb.instance_id,
                    (UpfHop(upf.instance_id, upf.incarnation, 'psa', 'N3', 'N6'),), context['PDUAddress'], proof, 'active'))
            except (ActuationBlocked, KeyError, TypeError, ValueError, OSError) as error:
                _session_read_failure('installed_session', error)
                issue('sessions', 'Native session/path identity, source or supported single-UPF projection unavailable')
        candidate_facts, candidate_receipts, candidate_issues = self._candidates(instance_snapshot, frame, deadline_at)
        receipts.extend(candidate_receipts)
        issues.extend(candidate_issues)
        evidence = Evidence('native-session-fact-capture', min(r.observed_at for r in receipts),
            self._overall_until(receipts, deadline_at), snapshot_revision, 'city',
            'partial' if issues else 'complete',
            tuple(ref for r in receipts for ref in r.evidence_refs))
        return CitySnapshot(*expected[:3], expected[3], evidence, sessions=tuple(rows),
                            collection_receipts=tuple(receipts), collection_issues=tuple(issues), **candidate_facts)


class _CurrentCitySessionFactReader(CitySessionFactReader):
    def _resolved_type(self):
        return type(self)

    def _source_stamp(self, value):
        stamp = _stamp(value)
        return type(stamp) in (int, float) and math.isfinite(stamp) and stamp <= self.clock()

    def _candidate_until(self, frame, observed, deadline, items):
        return None

    def _population_valid(self, frame):
        _current_population(frame, self.clock())
        return True

    def _population_until(self, frame):
        return None

    def _interval_valid(self, observed, until):
        return type(observed) in (int, float) and math.isfinite(observed) and observed <= self.clock()

    def _registration_ready(self, member):
        from backend.onprem.domain.evidence.registration import (
            RegistrationCorroboration, _registration_readiness)
        proof = member.proof
        if type(proof) is not RegistrationCorroboration:
            return False
        return _registration_readiness(proof, member.native_snapshot,
            clock_valid=self._interval_valid(proof.observed_at, None))['registrationReady']

    def _instance_problem(self, proof, revision, scope, now):
        if (proof.revision != revision or proof.scope != scope or proof.completeness != 'complete'
                or not proof.source or not proof.evidence_refs or proof.observed_at.tzinfo is None
                or proof.observed_at > now):
            return 'current-instance-source-invalid'
        return None

    def _path_until(self, frame, path, deadline):
        return None

    def _overall_until(self, receipts, deadline):
        return None


class CurrentCitySessionSourceReader(CitySessionFactReader):
    """Configured current-only source; configuration never grants a live cut.

    Its raw transport template has no data-age setting. Only capture_current
    can qualify its native sources with a real operation and terminal closure.
    """
    def __init__(self, **arguments):
        super().__init__(**arguments)
        if self.paths.maximum_age is not None:
            raise ValueError('Current session source must not configure a data maximum age')

    def for_pdu_target(self, upf_instance_id):
        from copy import copy
        names = [name for name, instance in self.instances['upf'].items()
                 if instance == upf_instance_id and name in self.paths.targets]
        if len(names) != 1:
            raise ActuationBlocked('Exact selected PDU UPF source required')
        scoped = copy(self)
        scoped._pdu_target = names[0]
        return scoped

    def capture(self, **arguments):
        raise ActuationBlocked('Current session source requires qualified current capture')

    def capture_scoped(self, **arguments):
        raise ActuationBlocked('Current session source requires qualified current capture')

    def resolve_for_capture(self, **arguments):
        raise ActuationBlocked('Current session source requires qualified current capture')
