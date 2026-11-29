"""application execution responsibilities."""

from backend.onprem.core.time_codec import EVIDENCE_WINDOW, age_fresh
from backend.onprem.domain.city.profiles import DIRECTIONAL_RECEIVER_INTERVAL_SECONDS
from backend.onprem.storage.core.connection import open_db, DatabaseError
from backend.onprem.storage.core import sql as native_sql
from backend.onprem.storage.core.sql import execute as execute_statement
import json
import math
import re
import time
from datetime import datetime, timedelta, timezone
from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.domain.intents.contracts import compact_json_digest as digest
from copy import deepcopy
from pathlib import Path
from backend.onprem.storage.intents.applications import ApplicationCommandJournal, command_key
from backend.onprem.runtime.resources.application_readback import ApplicationReadback, _name
from backend.onprem.runtime.resources.application_readback import (
    ApplicationDeletionPending,
    ApplicationNotSettled,
    ApplicationPodNotReady,
    application_manifest,
    transient_census_failure,
)


class ApplicationLifecycleController:
    def __init__(self, client, journal, *, templates, slots, binding_reader, readback=None, clock=time.time):
        self.client, self.clock, self.bindings = client, clock, binding_reader
        self.remove_dispatch = None
        self.poll_seconds, self.sleep = 1.0, time.sleep
        self.journal = ApplicationCommandJournal(journal)
        self.readback = readback or ApplicationReadback(client, clock=clock)
        self.templates, self.slots = deepcopy(templates), deepcopy(slots)
        self.validate_catalog(self.templates, self.slots)

    @staticmethod
    def validate_catalog(templates, slots):
        """Pure native template validation shared by commissioning and freeze."""
        if not templates or not slots:
            raise ValueError('Fixed application templates and slots required')
        for key, template in templates.items():
            _name(key)
            optional_network = {'endpoint_interface', 'network_attachment'} if 'endpoint_interface' in template else set()
            optional_direction = {'direction_listeners'} if 'direction_listeners' in template else set()
            optional_probe = {'application_probe'} if 'application_probe' in template else set()
            probe = template.get('application_probe')
            if probe is not None:
                from backend.onprem.runtime.traffic.application_probe import validate_profile, PROFILE_FIELDS
                if set(probe) != PROFILE_FIELDS | {'container', 'measurementDefinitionRef'} or probe['measurementDefinitionRef'] != 'udp-application-echo-roundtrip-v1':
                    raise ValueError('Exact application echo profile required')
                validate_profile({k: probe[k] for k in PROFILE_FIELDS})
                _name(probe['container'])
            if (set(template) != {'pod', 'service', 'container', 'port', 'protocol'} | optional_network | optional_direction | optional_probe
                    or template['protocol'] not in ('TCP', 'UDP') or type(template['port']) is not int or not 1 <= template['port'] <= 65535):
                raise ValueError('Approved controlled receiver template required')
            if optional_network:
                _name(template['network_attachment'])
                if template['endpoint_interface'] != 'n6':
                    raise ValueError('Only a fixed commissioned N6 interface is supported')
            _name(template['container'])
            pod = template['pod']
            if (pod.get('kind') != 'Pod' or template['service'].get('kind') != 'Service'
                    or pod['spec'].get('hostNetwork') or pod['spec'].get('hostPID')
                    or pod['spec'].get('initContainers') or pod['spec'].get('volumes')
                    or len(pod['spec'].get('containers', [])) != (2 if optional_direction else 1) + bool(optional_probe)):
                raise ValueError('Only isolated approved receiver processes are commissioned')
            listeners = template.get('direction_listeners', {})
            if probe and {c['name'] for c in pod['spec']['containers']} != {
                    template['container'], probe['container'], *[v['container'] for v in listeners.values()]}:
                raise ValueError('Exact commissioned application echo container required')
            if optional_direction:
                if (set(listeners) != {'ul', 'dl'} or any(not isinstance(v, dict) or set(v) != {'container', 'port'}
                        or type(v['port']) is not int or not 1 <= v['port'] <= 65535 for v in listeners.values())
                        or len({v['container'] for v in listeners.values()}) != 2
                        or len({v['port'] for v in listeners.values()}) != 2
                        or listeners['ul'] != {'container': template['container'], 'port': template['port']}
                        or {c['name'] for c in pod['spec']['containers']} != {v['container'] for v in listeners.values()} | ({probe['container']} if probe else set())):
                    raise ValueError('Exact two-direction receiver catalog required')
            for container in pod['spec']['containers']:
                security = container.get('securityContext', {})
                if (not re.fullmatch(r'[^@]+@sha256:[a-f0-9]{64}', container.get('image', ''))
                    or security.get('privileged') or security.get('allowPrivilegeEscalation') is not False
                    or security.get('capabilities', {}).get('drop') != ['ALL']
                    or not container.get('readinessProbe') or not container.get('resources', {}).get('requests')):
                    raise ValueError('Pinned bounded application with readiness probe and least privilege required')
                if probe and container['name'] == probe['container']:
                    if (probe['container'] == template['container'] or probe['port'] in {template['port'], *[v['port'] for v in listeners.values()]}
                            or container.get('command') != ['/usr/local/bin/cityverse-traffic-manager', '--application-echo', ':' + str(probe['port'])]
                            or container.get('args')
                            or container.get('readinessProbe', {}).get('exec', {}).get('command') != ['/usr/local/bin/cityverse-traffic-manager', '--application-echo-check', '127.0.0.1:' + str(probe['port'])]
                            or any(not any(p.get('port') == probe['port'] and p.get('targetPort') == probe['port'] and p.get('protocol') == protocol
                                for p in template['service']['spec']['ports']) for protocol in ('TCP','UDP'))):
                        raise ValueError('Fixed application echo listener and Service required')
                elif optional_direction:
                    listener = next(v for v in listeners.values() if v['container'] == container['name'])
                    expected_command = ['iperf3', '-s', '-p', str(listener['port']), '--json-stream',
                                        '--forceflush', '-i', str(DIRECTIONAL_RECEIVER_INTERVAL_SECONDS)]
                    if (container.get('command') != expected_command
                            or container.get('args')
                            or any(not any(p.get('port') == listener['port'] and p.get('targetPort') == listener['port']
                                and p.get('protocol') == protocol for p in template['service']['spec']['ports']) for protocol in ('TCP', 'UDP'))):
                        raise ValueError('Fixed native directional listener and Service ports required')
        for target, slot in slots.items():
            _name(target)
            extra = {'n6_ip_cidr'} if 'n6_ip_cidr' in slot else set()
            if (set(slot) != {'template_id', 'node_ids', 'pod_name', 'service_name', 'endpoint_id'} | extra
                    or slot['template_id'] not in templates or not slot['node_ids']):
                raise ValueError('Fixed application slot required')
            if extra:
                import ipaddress
                ipaddress.IPv4Interface(slot['n6_ip_cidr'])
                if not templates[slot['template_id']].get('endpoint_interface'):
                    raise ValueError('Slot N6 address requires commissioned interface template')
            for field in ('pod_name', 'service_name', 'endpoint_id'):
                _name(slot[field])
            for node in slot['node_ids']:
                _name(node)
        for field in ('pod_name', 'service_name', 'endpoint_id'):
            if len({s[field] for s in slots.values()}) != len(slots):
                raise ValueError('Application slot native identities must be unique')
        native_addresses = set()
        for slot in slots.values():
            template = templates[slot['template_id']]
            if template.get('endpoint_interface'):
                import ipaddress
                networks = json.loads(template['pod'].get('metadata', {}).get('annotations', {}).get('k8s.v1.cni.cncf.io/networks', '[]'))
                matches = [n for n in networks if n.get('name') == template['network_attachment'] and n.get('interface') == 'n6']
                if len(matches) != 1 or len(matches[0].get('ips', [])) != 1:
                    raise ValueError('Exact N6 template attachment address required')
                address = str(ipaddress.IPv4Interface(slot.get('n6_ip_cidr', matches[0]['ips'][0])).ip)
                key = (template['network_attachment'], address)
                if key in native_addresses:
                    raise ValueError('Application slots cannot share a static N6 address')
                native_addresses.add(key)

    def _slot(self, target):
        _name(target)
        if target not in self.slots:
            rows = [r for r in self.journal.scenario_instances() if r['instanceId'] == target]
            if len(rows) != 1:
                raise ActuationBlocked('Application target is not commissioned')
            saved = rows[0]
            base = self.slots.get(saved['slotId'])
            if base is None or saved['request']['slotDigest'] != digest(base):
                raise ActuationBlocked('Scenario application commissioned slot changed')
            return saved['slot'], self.templates[base['template_id']]
        slot = self.slots[target]
        return slot, self.templates[slot['template_id']]

    def _refs(self, target):
        if self.bindings is None:
            raise ActuationBlocked('Native endpoint reference registry unavailable')
        proof = self.bindings.inspect_application(target)
        if (not isinstance(proof, dict) or not proof.get('version')
                or type(proof.get('references')) is not int or proof['references'] < 0
                or type(proof.get('accepting')) is not bool
                or type(proof.get('observed_at')) not in (int, float)
                or not age_fresh(self.clock() - proof['observed_at'], EVIDENCE_WINDOW)):
            raise ActuationBlocked('Fresh native endpoint references unavailable')
        return proof

    def _read_endpoint(self, target, slot, template):
        if target in self.slots:
            return self.readback.endpoint(slot, template)
        return self.readback.endpoint(slot, template, scenario_receiver=True)

    def endpoint(self, target):
        slot, template = self._slot(target)
        state = self._read_endpoint(target, slot, template)
        record = self.journal.target(target)
        if state.get('exists'):
            self._owned_pod(target, record, expected_uid=state['pod_uid'])
        result = dict(state, target_id=target, owner_id=record['owner_id'], operation_id=record['operation_id'])
        if target not in self.slots:
            result['scenario_run_id'] = record['owner_id']
        return result

    def inspect(self, target):
        slot, template = self._slot(target)
        record = self.journal.target(target)
        native = self._read_endpoint(target, slot, template)
        refs = self._refs(target)
        activity = None
        if native.get('exists'):
            self._owned_pod(target, record, expected_uid=native['pod_uid'])
            if refs.get('pod_uid') not in (None, native['pod_uid']):
                raise ActuationBlocked('Application endpoint references belong to another Pod')
            try:
                activity = self.readback.activity(slot, template, native['pod_uid'])
            except ActuationBlocked:
                pass  # Unknown is null; it can never authorize remove/restore.
        value = dict(native, source='native-application-controller', target_id=target,
            journal_revision=record['revision'],
            owner_id=record['owner_id'], operation_id=record['operation_id'], template_id=slot['template_id'],
            # A Pod that never started a container (no containerID) has no process, hence no connection.
            active_connections=activity['active_connections'] if activity else (
                0 if native.get('exists') is False
                or native.get('exists') is True and native.get('container_id') is None else None),
            endpoint_references=refs['references'], accepting=refs['accepting'],
            activity_ref=digest(activity) if activity else None, binding_version=refs['version'],
            readback_pending=bool(record['busy']) or native.get('exists') is True and native.get('ready') is not True, cleanup_pending=False)
        if native.get('exists') is False:
            value['node_id'] = record.get('node_id')
        value['placement_capacity_verified'] = any(self.readback.capacity(node, template) for node in slot['node_ids']) if not native.get('exists') else True
        value['version'] = digest([record, {k: v for k, v in native.items() if k != 'observed_at'}, refs['version'], value['active_connections']])
        return value

    def capabilities(self):
        configured = (self.bindings is not None and callable(getattr(self.bindings, 'begin_drain_application', None))
                      and callable(getattr(self.bindings, 'set_accepting', None)))
        if configured:
            try:
                for target, slot in self.slots.items():
                    self._refs(target)
                    if not any(self.readback.capacity(node, self.templates[slot['template_id']]) for node in slot['node_ids']):
                        configured = False
                        break
            except Exception:
                configured = False
        return dict(verified=configured, compare_and_swap=True, place_application=configured, drain_application=configured,
                    remove_application=configured, observed_at=self.clock(), source='native-application-controller')

    def _authority(self, authority):
        if set(authority) != {'owner_id', 'operation_id', 'expected_version'} or any(not isinstance(v, str) or not v or len(v) > 256 for v in authority.values()):
            raise ValueError('Exact application authority required')

    def _replay(self, target, action, authority, parameters):
        self._authority(authority)
        key = command_key(target, action, authority, parameters)
        for previous_key, command in self.journal.commands():
            if previous_key == key:
                if command['authority'] != authority or command['parameters'] != parameters:
                    raise ActuationBlocked('Application command replay differs')
                return dict(accepted=True, target_id=target, readback_pending=command['phase'] not in ('deployed', 'removed', 'drained', 'restored', 'abandoned'), replay=True)
        return None

    def _before(self, target, authority):
        self._authority(authority)
        before = self.inspect(target)
        if before['version'] != authority['expected_version'] or before['owner_id'] not in (None, authority['owner_id']):
            raise ActuationBlocked('Application native version or owner changed')
        return before

    def _owned_pod(self, target, record, *, expected_uid=None):
        slot, _ = self._slot(target)
        pod = self.readback._pod(slot['pod_name'])
        if pod is None:
            raise ActuationBlocked('Owned application Pod disappeared')
        labels = pod['metadata'].get('labels', {})
        pins = [r for r in record['resources'] if r['kind'] == 'Pod']
        creator = pins[0] if pins else record
        if (labels.get('cityverse.io/application-target') != target
                or labels.get('cityverse.io/application-owner') != digest(creator['owner_id'])[:32]
                or labels.get('cityverse.io/application-operation') != digest(creator['operation_id'])[:32]
                or expected_uid is not None and pod['metadata']['uid'] != expected_uid):
            raise ActuationBlocked('Exact application Pod ownership unavailable')
        if pins and (len(pins) != 1 or pins[0]['uid'] != pod['metadata']['uid']):
            raise ActuationBlocked('Application Pod UID replaced')
        return pod

    def deploy(self, target, *, template_id, node_id, deployment_executor=None,
               allocation_id=None, site_id=None, node_hostname=None, deadline_at=None,
               _resume_key=None, _verified_pod=None, **authority):
        slot, template = self._slot(target)
        parameters = dict(template_id=template_id, node_id=node_id)
        if target not in self.slots and deployment_executor is None:
            raise ActuationBlocked('Scenario application requires shared capacity admission')
        if target in self.slots and any(r['slotId'] == target and r['state'] != 'removed'
                                       for r in self.journal.scenario_instances()):
            raise ActuationBlocked('Commissioned slot is reserved by a scenario application')
        if deployment_executor is not None:
            if not all((allocation_id, site_id, node_hostname, deadline_at)):
                raise ActuationBlocked('Explicit application deployment admission context required')
            parameters.update(allocation_id=allocation_id, site_id=site_id, node_hostname=node_hostname)
        replay = self._replay(target, 'deploy', authority, parameters)
        if replay and _resume_key is None:
            return replay
        if _resume_key is None:
            before = self._before(target, authority)
        else:
            if (deployment_executor is None or not replay
                    or command_key(target, 'deploy', authority, parameters) != _resume_key
                    or self.journal.target(target)['busy'] != _resume_key):
                raise ActuationBlocked('Exact unsent application command required')
            before = self.inspect(target)
        if (before['exists'] is not (_verified_pod is not None)
                or (_verified_pod is not None and before.get('pod_uid') != _verified_pod['uid'])
                or template_id != slot['template_id'] or node_id not in slot['node_ids']
                or not self.readback.capacity(node_id, template)):
            raise ActuationBlocked('Absent application and approved native capacity required')
        # An existing Service at the commissioned name is never adopted.
        if self.client.call('get', 'services', '--field-selector', 'metadata.name=' + slot['service_name'], '-o', 'json')['items']:
            raise ActuationBlocked('Commissioned application Service already exists')
        key = _resume_key
        if key is None:
            key, _, _ = self.journal.claim(target, 'deploy', authority, parameters, before)
        labels = {'cityverse.io/application-target': target, 'cityverse.io/application-owner': digest(authority['owner_id'])[:32],
                  'cityverse.io/application-operation': digest(authority['operation_id'])[:32]}
        resources = [] if _verified_pod is None else [_verified_pod]
        try:
            for kind, name, body in [('Pod', slot['pod_name'], template['pod']), ('Service', slot['service_name'], template['service'])]:
                if kind == 'Pod' and _verified_pod is not None:
                    continue
                if kind == 'Service' and deployment_executor is not None:
                    # Fix A: a namespace-wide census cannot be quiet while the
                    # new Pod's status is still moving. Admit the Service only
                    # after THIS Pod (by journaled UID) is Ready.
                    self._await_pod_ready(slot, next(r for r in resources if r['kind'] == 'Pod'),
                                          deadline_at=deadline_at)
                manifest = application_manifest(slot, template, target=target, owner_id=authority['owner_id'],
                    operation_id=authority['operation_id'], node_id=node_id, namespace=self.client.namespace,
                    kind=kind, node_hostname=node_hostname if deployment_executor is not None else None)
                self.journal.advance(key, 'dispatching_' + kind.lower(), resources=resources)
                if deployment_executor is None:
                    actual = self.client.call('create', '-f', '-', '-o', 'json', body=manifest)
                else:
                    if kind == 'Pod':
                        manifest['spec'].setdefault('nodeSelector', {})['kubernetes.io/hostname'] = node_hostname
                    self._execute_admitted(deployment_executor, claim_id='app-' + digest([target, kind])[:48],
                        owner_ref=allocation_id, operation_id=authority['operation_id'], site_id=site_id,
                        manifest=manifest, deadline_at=deadline_at)
                    rows = self.client.call('get', 'pods' if kind == 'Pod' else 'services',
                        '--field-selector', 'metadata.name=' + name, '-o', 'json')['items']
                    if len(rows) != 1:
                        raise ActuationBlocked('Admitted application native readback missing')
                    actual = rows[0]
                    if any(actual['metadata'].get('labels', {}).get(k) != v for k, v in labels.items()):
                        raise ActuationBlocked('Admitted application native identity labels differ')
                if actual.get('metadata', {}).get('name') != name or not actual['metadata'].get('uid'):
                    raise ActuationBlocked('Application create acknowledgement unavailable')
                resources.append({'kind': kind, 'name': name, 'uid': actual['metadata']['uid'], 'owner_id': authority['owner_id'], 'operation_id': authority['operation_id']})
                self.journal.advance(key, 'created_' + kind.lower(), resources=resources)
            with self.journal.connect() as db:
                execute_statement(db, native_sql.Query.APPLICATIONS_675)
                record = self.journal.target(target, db)
                record['node_id'] = node_id
                self.journal.save(target, record, db)
            if deployment_executor is not None:
                self._verify_settled(target, slot, template,
                    next(r for r in resources if r['kind'] == 'Pod'), deadline_at=deadline_at)
            self.journal.advance(key, 'deployed', resources=resources, finish=True)
        except ApplicationPodNotReady as exc:
            # Explicit failure, not a lock: keep the exact Pod pin so cleanup
            # can delete it by UID, but release the busy claim.
            self.journal.advance(key, 'abandoned', resources=resources, finish=True)
            raise ActuationBlocked('Application Pod did not become Ready') from exc
        except Exception as exc:
            if deployment_executor is not None and not resources:
                from backend.onprem.domain.intents.allocations import AllocationConflict
                claim = deployment_executor.repository.deployment_claim('app-' + digest([target, 'Pod'])[:48])
                if isinstance(exc, AllocationConflict) and claim is None:
                    self.journal.advance(key, 'restored', resources=[], finish=True)
                    raise ActuationBlocked('Application admission rejected before dispatch') from exc
            self.journal.advance(key, 'recovery_required', resources=resources)
            raise ActuationBlocked('Application deployment requires independent readback') from exc
        return dict(accepted=True, target_id=target, service_effect_verified=False)

    def _remaining(self, deadline_at):
        return (deadline_at - datetime.now(timezone.utc)).total_seconds()

    def _execute_admitted(self, executor, *, claim_id, owner_ref, operation_id, site_id, manifest, deadline_at):
        """Run the shared admission; re-read it while only the census raced a status write.

        A retry is allowed only while no deployment claim exists (so nothing
        was admitted or sent) and only for the closed census-race failures.
        """
        while True:
            try:
                return executor.execute(claim_id=claim_id, owner_kind='allocation', owner_ref=owner_ref,
                    operation_id=operation_id, site_id=site_id, manifest=manifest, deadline_at=deadline_at)
            except Exception as exc:
                remaining = self._remaining(deadline_at)
                if (not transient_census_failure(exc) or remaining <= self.poll_seconds
                        or executor.repository.deployment_claim(claim_id) is not None):
                    raise
                self.sleep(min(self.poll_seconds, remaining))

    def _await_pod_ready(self, slot, pin, *, deadline_at):
        """Wait (never fail) for this exact Pod UID to be Ready; only timeout or identity loss fails."""
        while True:
            pod = self.readback._pod(slot['pod_name'])
            if pod is None:
                raise ApplicationPodNotReady('Application Pod disappeared before Ready')
            meta, status = pod.get('metadata', {}), pod.get('status', {})
            labels = meta.get('labels', {})
            if (meta.get('uid') != pin['uid'] or meta.get('deletionTimestamp')
                    or labels.get('cityverse.io/application-owner') != digest(pin['owner_id'])[:32]
                    or labels.get('cityverse.io/application-operation') != digest(pin['operation_id'])[:32]):
                raise ApplicationPodNotReady('Application Pod identity changed before Ready')
            if status.get('phase') in ('Failed', 'Succeeded'):
                raise ApplicationPodNotReady('Application Pod terminated before Ready')
            if (status.get('phase') == 'Running'
                    and any(c.get('type') == 'Ready' and c.get('status') == 'True'
                            for c in status.get('conditions', ()))):
                return pod
            remaining = self._remaining(deadline_at)
            if remaining <= 0:
                raise ApplicationPodNotReady('Application Pod not Ready before the deadline')
            self.sleep(min(self.poll_seconds, remaining))

    def _verify_settled(self, target, slot, template, pod_pin, *, deadline_at):
        """Identity + Ready + functional probe for THIS Pod and Service only.

        Replaces the namespace-wide post-create census: the exact Pod UID is
        Ready behind its Service/EndpointSlice and the commissioned listener
        answers a native readback probe (socket state inside the container).
        """
        while True:
            try:
                state = self._read_endpoint(target, slot, template)
                if (state.get('exists') is True and state.get('pod_uid') == pod_pin['uid']
                        and state.get('ready') is True and state.get('endpoint_verified') is True):
                    activity = self.readback.activity(slot, template, pod_pin['uid'])
                    if activity.get('listening') is True and activity.get('pod_uid') == pod_pin['uid']:
                        return state
            except ActuationBlocked:
                pass
            remaining = self._remaining(deadline_at)
            if remaining <= 0:
                raise ApplicationNotSettled('Application Service endpoint or listener not verified before the deadline')
            self.sleep(min(self.poll_seconds, remaining))

    def settle_unresolved_deploy(self, target, *, owner_id):
        """Cleanup only: close this run's uncertain deploy by exact native identity.

        Pins whatever of this command's Pod/Service exists (UID and ownership
        labels verified, journal pins must agree) and releases busy, so the
        ordinary UID/CAS removal can run. Never creates or deletes anything.
        """
        record = self.journal.target(target)
        key = record['busy']
        if key is None:
            return False
        command = dict(self.journal.commands()).get(key)
        if (command is None or command['action'] != 'deploy' or command['target_id'] != target
                or command['authority']['owner_id'] != owner_id or record['owner_id'] != owner_id
                or command['phase'] not in {'prepared', 'dispatching_pod', 'created_pod',
                                            'dispatching_service', 'created_service', 'recovery_required'}):
            raise ActuationBlocked('Only this run\'s uncertain deployment may be settled for cleanup')
        slot, _ = self._slot(target)
        authority = command['authority']
        expected = {'cityverse.io/application-target': target,
                    'cityverse.io/application-owner': digest(authority['owner_id'])[:32],
                    'cityverse.io/application-operation': digest(authority['operation_id'])[:32]}
        saved = {(r['kind'], r['name']): r['uid'] for r in record['resources']}
        recovered = []
        for kind, plural, name in [('Pod', 'pods', slot['pod_name']), ('Service', 'services', slot['service_name'])]:
            rows = self.client.call('get', plural, '--field-selector', 'metadata.name=' + name, '-o', 'json')['items']
            if not rows:
                if (kind, name) in saved:
                    raise ActuationBlocked('Journaled application resource disappeared before cleanup settle')
                continue
            meta = rows[0]['metadata']
            if (len(rows) != 1 or any(meta.get('labels', {}).get(k) != v for k, v in expected.items())
                    or saved.get((kind, name), meta.get('uid')) != meta.get('uid') or not meta.get('uid')):
                raise ActuationBlocked('Application resource belongs to another command')
            recovered.append(dict(kind=kind, name=name, uid=meta['uid'],
                owner_id=authority['owner_id'], operation_id=authority['operation_id']))
        if not recovered:
            raise ActuationBlocked('No native application resource to settle; unsent proof required')
        self.journal.advance(key, 'abandoned', resources=recovered, finish=True)
        return True

    def drain(self, target, **authority):
        replay = self._replay(target, 'drain', authority, {})
        if replay:
            return replay
        before = self._before(target, authority)
        if before['owner_id'] != authority['owner_id']:
            raise ActuationBlocked('Drain requires owned application')
        key, _, _ = self.journal.claim(target, 'drain', authority, {}, before)
        try:
            self.bindings.begin_drain_application(target, owner_id=authority['owner_id'], operation_id=authority['operation_id'], expected_version=before['binding_version'])
            proof = self._refs(target)
            if proof['accepting']:
                raise ActuationBlocked('Application admission drain unconfirmed')
            self.journal.advance(key, 'drained', finish=True)
        except Exception:
            self.journal.advance(key, 'recovery_required')
            raise
        return dict(accepted=True, target_id=target, draining=True)

    def _delete_resources(self, target, record, key, *, deadline_at=None):
        # Delete the Service before its Pod, always with native UID and RV CAS.
        for pin in sorted(record['resources'], key=lambda r: r['kind'] != 'Service'):
            plural = 'services' if pin['kind'] == 'Service' else 'pods'
            rows = self.client.call('get', plural, '--field-selector', 'metadata.name=' + pin['name'], '-o', 'json')['items']
            if not rows:
                continue
            if len(rows) != 1 or rows[0]['metadata'].get('uid') != pin['uid']:
                raise ActuationBlocked('Application native resource UID changed')
            native = rows[0]
            expected = {'cityverse.io/application-target': target,
                'cityverse.io/application-owner': digest(pin['owner_id'])[:32],
                'cityverse.io/application-operation': digest(pin['operation_id'])[:32]}
            if not all(native['metadata'].get('labels', {}).get(k) == v for k, v in expected.items()):
                raise ActuationBlocked('Application native resource ownership changed')
            body = {'apiVersion': 'v1', 'kind': 'DeleteOptions', 'preconditions':
                {'uid': pin['uid'], 'resourceVersion': native['metadata']['resourceVersion']}}
            route = '/api/v1/namespaces/' + self.client.namespace + '/' + plural + '/' + pin['name']
            self.journal.advance(key, 'deleting_' + pin['kind'].lower())
            if self.remove_dispatch is not None:
                dispatch_deadline = (
                    min(deadline_at, datetime.now(timezone.utc) + timedelta(seconds=30))
                    if deadline_at is not None else None
                )
                self.remove_dispatch(target=target, pin=pin, command_key=key,
                    native=native, body=body, deadline_at=dispatch_deadline)
            else:
                self.client.call('delete', '--raw', route, '-f', '-', body=body)
            if self.client.call('get', plural, '--field-selector', 'metadata.name=' + pin['name'], '-o', 'json')['items']:
                raise ApplicationDeletionPending('Application native deletion pending')
        slot, _ = self._slot(target)
        for plural, name in [('pods', slot['pod_name']), ('services', slot['service_name'])]:
            if self.client.call('get', plural, '--field-selector', 'metadata.name=' + name, '-o', 'json')['items']:
                raise ActuationBlocked('Application removal native census is not empty')

    def remove(self, target, *, deadline_at=None, **authority):
        if target not in self.slots:
            from hashlib import sha256
            run = self.journal.scenario_run(authority.get('owner_id'))
            saved = run.get('saved')
            if not run.get('stopped') or not saved:
                raise ActuationBlocked('Scenario application results must be durably saved before removal')
            path = Path(saved['path'])
            if path.is_symlink() or not path.is_file() or sha256(path.read_bytes()).hexdigest() != saved['sha256']:
                raise ActuationBlocked('Scenario application saved results cannot be verified')
        replay = self._replay(target, 'remove', authority, {})
        if replay:
            return replay
        before = self._before(target, authority)
        if (before['owner_id'] != authority['owner_id'] or before['accepting'] is not False
                or before['active_connections'] != 0 or before['endpoint_references'] != 0):
            raise ActuationBlocked('Application must drain native activity and endpoint references')
        key, _, _ = self.journal.claim(target, 'remove', authority, {}, before)
        try:
            # Re-read native activity and durable refs after the deletion claim.
            latest = self.inspect(target)
            if latest['active_connections'] != 0 or latest['endpoint_references'] != 0 or latest['accepting'] is not False:
                raise ActuationBlocked('Application acquired activity during removal')
            self._delete_resources(target, self.journal.target(target), key, deadline_at=deadline_at)
            self.journal.advance(key, 'removed', resources=[], finish=True)
        except ApplicationDeletionPending:
            self.journal.advance(key, 'cleanup_pending')
            return dict(accepted=True, target_id=target, cleanup_pending=True, readback_pending=True)
        except Exception:
            self.journal.advance(key, 'recovery_required')
            raise
        return dict(accepted=True, target_id=target, service_effect_verified=False)

    def restore(self, target, before, **authority):
        parameters = {'before_digest': digest(before), 'before_version': before.get('version')}
        replay = self._replay(target, 'restore', authority, parameters)
        if replay:
            return replay
        actual = self._before(target, authority)
        if actual['readback_pending'] and self.journal.target(target)['busy']:
            record = self.journal.target(target)
            slot, _ = self._slot(target)
            pins = {(r['kind'], r['name']): r['uid'] for r in record['resources']}
            for kind, plural, name in [('Pod', 'pods', slot['pod_name']), ('Service', 'services', slot['service_name'])]:
                rows = self.client.call('get', plural, '--field-selector', 'metadata.name=' + name, '-o', 'json')['items']
                if rows and (len(rows) != 1 or pins.get((kind, name)) != rows[0]['metadata'].get('uid')):
                    raise ActuationBlocked('Read back uncertain application resources before restoration')
        def baseline_matches(saved):
            fields = ('source', 'target_id', 'version', 'exists', 'pod_uid', 'owner_id', 'operation_id', 'node_id', 'template_id', 'accepting')
            return all(before.get(k) == saved.get(k) for k in fields)
        if before.get('exists') is True:
            drains = [c for _, c in self.journal.commands() if c['target_id'] == target and c['action'] == 'drain'
                and c['authority']['owner_id'] == authority['owner_id'] and c['authority']['operation_id'] == authority['operation_id']
                and c['phase'] == 'drained' and baseline_matches(c['before'])]
            if (len(drains) != 1 or actual.get('pod_uid') != before.get('pod_uid')
                    or actual.get('endpoint_revision') != before.get('endpoint_revision')):
                raise ActuationBlocked('Exact unchanged drain baseline required')
            key, _, _ = self.journal.claim(target, 'restore', authority, parameters,
                                          dict(before, journal_revision=actual['journal_revision']))
            try:
                self.bindings.set_accepting(target, before['accepting'], authority['owner_id'],
                                             authority['operation_id'], actual['binding_version'])
                self.journal.advance(key, 'restored', finish=True)
            except Exception:
                self.journal.advance(key, 'recovery_required')
                raise
            return dict(accepted=True, restored=True, target_id=target, service_effect_verified=False)
        # Only undo this operation's newly created idle application. Removed
        # existing processes cannot be resurrected with their original UID.
        originals = [c for _, c in self.journal.commands() if c['target_id'] == target and c['action'] == 'deploy'
                     and c['authority']['owner_id'] == authority['owner_id'] and c['authority']['operation_id'] == authority['operation_id']]
        if len(originals) != 1 or not baseline_matches(originals[0]['before']) or before.get('exists') is not False:
            raise ActuationBlocked('Exact original application deployment baseline required')
        if actual['exists']:
            if actual['active_connections'] != 0 or actual['endpoint_references'] != 0:
                raise ActuationBlocked('Application restoration must wait for native drain')
        claim_baseline = dict(before, journal_revision=actual['journal_revision'])
        if actual['readback_pending']:
            claim_baseline['journal_revision'] = self.journal.release_for_compensation(target, authority, actual['journal_revision'])
        key, _, _ = self.journal.claim(target, 'restore', authority, parameters, claim_baseline)
        try:
            if actual['exists'] and actual['accepting']:
                self.journal.advance(key, 'restoration_draining')
                self.bindings.begin_drain_application(target, owner_id=authority['owner_id'], operation_id=authority['operation_id'], expected_version=actual['binding_version'])
            latest = self.inspect(target)
            if (latest['active_connections'] != 0 or latest['endpoint_references'] != 0
                    or latest['exists'] and latest['accepting'] is not False):
                raise ActuationBlocked('Application restoration drain unconfirmed')
            self._delete_resources(target, self.journal.target(target), key)
            self.journal.advance(key, 'restored', resources=[], finish=True)
        except Exception:
            self.journal.advance(key, 'recovery_required')
            raise
        return dict(accepted=True, restored=True, target_id=target, service_effect_verified=False)

    def recover_pending(self):
        # Readback only. A process crash cannot authorize another create/delete.
        for key, command in self.journal.commands():
            if command['phase'] in ('deployed', 'removed', 'restored', 'drained', 'abandoned'):
                continue
            target = command['target_id']
            record = self.journal.target(target)
            if record['busy'] != key:
                continue
            slot, template = self._slot(target)
            if command['action'] == 'restore' and command['before'].get('exists') is True:
                before = command['before']
                native = self._read_endpoint(target, slot, template)
                references = self._refs(target)
                if (native.get('pod_uid') == before.get('pod_uid')
                        and native.get('endpoint_revision') == before.get('endpoint_revision')
                        and native.get('ready') == before.get('ready')
                        and references['accepting'] == before.get('accepting')):
                    self._owned_pod(target, record, expected_uid=native['pod_uid'])
                    self.journal.advance(key, 'restored', finish=True)
                continue
            if command['action'] in ('remove', 'restore'):
                absent = True
                for pin in record['resources']:
                    plural = 'services' if pin['kind'] == 'Service' else 'pods'
                    rows = self.client.call('get', plural, '--field-selector', 'metadata.name=' + pin['name'], '-o', 'json')['items']
                    if rows:
                        if len(rows) != 1 or rows[0]['metadata'].get('uid') != pin['uid']:
                            raise ActuationBlocked('Application removal readback UID changed')
                        absent = False
                if absent and self._refs(target)['references'] == 0:
                    self.journal.advance(key, 'removed' if command['action'] == 'remove' else 'restored', resources=[], finish=True)
                continue
            if command['action'] == 'deploy':
                pod = self.readback._pod(slot['pod_name'])
                if pod:
                    self._owned_pod(target, record, expected_uid=pod['metadata']['uid'])
                recovered = []
                for kind, plural, name in [('Pod', 'pods', slot['pod_name']), ('Service', 'services', slot['service_name'])]:
                    rows = self.client.call('get', plural, '--field-selector', 'metadata.name=' + name, '-o', 'json')['items']
                    if not rows:
                        continue
                    labels = rows[0]['metadata'].get('labels', {})
                    if (len(rows) != 1 or labels.get('cityverse.io/application-target') != target
                            or labels.get('cityverse.io/application-owner') != digest(command['authority']['owner_id'])[:32]
                            or labels.get('cityverse.io/application-operation') != digest(command['authority']['operation_id'])[:32]):
                        raise ActuationBlocked('Application recovery resource belongs to another command')
                    recovered.append(dict(kind=kind, name=name, uid=rows[0]['metadata']['uid'],
                        owner_id=command['authority']['owner_id'], operation_id=command['authority']['operation_id']))
                endpoint = self._read_endpoint(target, slot, template)
                if endpoint.get('ready') and len(recovered) == 2:
                    self.journal.advance(key, 'deployed', resources=recovered, finish=True)
                else:
                    self.journal.advance(key, 'recovery_required', resources=recovered)

    def poll_readback(self, target):
        self.recover_pending()
        return self.inspect(target)

    def _stream_reader(self, target, expected_uid, direction, budget_seconds):
        slot, template = self._slot(target)
        if (direction not in {'ul', 'dl'} or not isinstance(expected_uid, str) or not expected_uid
                or len(expected_uid) > 256 or type(budget_seconds) not in (int, float)
                or not math.isfinite(budget_seconds) or not 0 < budget_seconds <= 10):
            raise ValueError('Bounded exact directional application stream request required')
        return self.readback.stream_reader(slot, template, expected_uid, direction=direction)

    def stream_probe(self, target, *, expected_uid, direction, budget_seconds):
        return self._stream_reader(target, expected_uid, direction, budget_seconds).probe(time.monotonic() + budget_seconds)

    def stream_read(self, target, *, expected_uid, direction, budget_seconds, cookie, cursor):
        reader = self._stream_reader(target, expected_uid, direction, budget_seconds)
        deadline = time.monotonic() + budget_seconds
        before = self._stream_lease(target, expected_uid, direction, deadline)
        result = reader.read(cookie, cursor, deadline)
        if self._stream_lease(target, expected_uid, direction, deadline) != before:
            raise ActuationBlocked('Application stream flow lease changed during read')
        return result

    def _stream_lease(self, target, expected_uid, direction, deadline):
        slot, template = self._slot(target)
        listener = template.get('direction_listeners', {}).get(direction)
        path = getattr(self.bindings, 'path', None)
        if listener is None or path is None:
            raise ActuationBlocked('Current native directional flow lease unavailable')
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise ActuationBlocked('Application stream flow lease read deadline expired')
        try:
            with open_db(Path(path), mode='ro', timeout=min(1, remaining)) as db:
                rows = [(key, json.loads(raw)) for key, raw in execute_statement(db, native_sql.Query.APPLICATIONS_908)]
        except (DatabaseError, ValueError, TypeError):
            raise ActuationBlocked('Current application listener lease unavailable') from None
        if len(rows) > 128:
            raise ActuationBlocked('Bounded application listener lease census exceeded')
        matches = [(key, value) for key, value in rows if value.get('application_instance_id') == target
            and value.get('application_pod_uid') == expected_uid and value.get('flow_direction') == direction
            and value.get('flow_port') == listener['port'] and value.get('flow_container') == listener['container']]
        if len(matches) != 1:
            raise ActuationBlocked('Exactly one current owned application listener lease required')
        return matches[0]
