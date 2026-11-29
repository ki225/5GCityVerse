"""Install one native SMF selection between verified session release and activation."""
from copy import copy
from hashlib import sha256
import json

from backend.onprem.domain.evidence.sessions import free_ran_census_fence
from backend.onprem.domain.intents.admission_contracts import (
    AdmissionBlocked, AdmissionIdentity, AdmissionInstallation, PendingAdmission)
from backend.onprem.runtime.policy.pending_admission import PendingAdmissionCoordinator
from backend.onprem.domain.intents.contracts import SessionKey, required
from backend.onprem.runtime.resources.clients import FixedOriginSessionQerApi, FixedOriginSmfAdmissionApi


def _need(condition, message):
    if not condition:
        raise AdmissionBlocked(message)


def _key(token):
    key = SessionKey(*json.loads(token))
    _need(key.token == token, 'Canonical session key required')
    return key


class ReplacementAdmissionPort:
    def __init__(self, control, inventory, coordinator, *, grants, writer_fence=None, dispatch_guard=None):
        self.control, self.inventory, self.coordinator = control, inventory, coordinator
        self.grants, self.writer_fence, self.dispatch_guard = grants, writer_fence, dispatch_guard

    @classmethod
    def from_service(cls, service, *, writer_fence=None, dispatch_guard=None):
        control = service.registry.get('assign_sessions').provider.api
        qos = service.registry.get('update_qos').provider.api
        _need(isinstance(qos, FixedOriginSessionQerApi), 'Commissioned native SMF inventory origin required')
        config = service.resource_configuration
        grants = {row['target_id'] for row in config.get('targets', ()) if row['action'] == 'assign_sessions'
                  and row.get('fixed_parameters') == {'mode':'reestablish'}}
        reader = getattr(getattr(service, 'observer', None), 'session_binding_reader', None)
        if not getattr(reader, 'current_upfs', None):
            # The post-action workload observer must resolve the selected UPF.
            # A static observer can only classify targets with exact service descriptors.
            descriptors = getattr(reader, 'upfs', {})
            grants &= {name for name,row in descriptors.items() if row.get('slice_instance_id') and row.get('native_node_ip')}
        _need(grants and config.get('managed_upf_actions_enabled') is True, 'Managed UPF assignment grant required')
        caps = control.capabilities()
        _need(caps.get('source') == 'native-upf-controller' and caps.get('assign_sessions') is True,
              'Native new-session admission unavailable')
        api = FixedOriginSmfAdmissionApi(qos.origin, timeout=qos.timeout, opener=qos.opener)
        return cls(control, qos.active_inventory, PendingAdmissionCoordinator(api), grants=grants,
                   writer_fence=writer_fence, dispatch_guard=dispatch_guard)

    def _read(self, old, target, owner):
        _need(target in self.grants, 'UPF target outside assignment grant')
        census = self.inventory()
        scope, boot, _, sessions = free_ran_census_fence(census, now=self.coordinator.clock(),
                maximum_age=self.coordinator.maximum_read_age_seconds, network_scope=old.network_scope)
        slot = []
        for row in sessions:
            key = _key(row['session_key'])
            _need((key.network_scope, key.supi, key.pdu_session_id, key.established_epoch, key.established_epoch,
                   boot, scope) == (row['networkScope'], row['supi'], row['sessionId'], row['establishedEpoch'],
                   row['smContextRef'], row['smf_boot_epoch'], row['networkScope']), 'SMF session identity mismatch')
            if (key.supi, key.pdu_session_id) == (old.supi, old.pdu_session_id):
                slot.append(row)
        _need(len(slot) <= 1, 'Ambiguous active PDU session')
        state = self.control.inspect(target)
        matches = [u for u in census['upfs'] if u['target_id'] == target]
        _need(len(matches) == 1 and state.get('source') == 'native-upf-controller'
              and state.get('target_id') == target and state.get('owner_id') in {None,owner}
              and all(state.get(k) is True for k in ('exists','ready','pfcp_associated','path_verified','smf_selected'))
              and state.get('pod_uid') and state.get('native_upf_id') == matches[0]['upf_id']
              and state.get('kernel_epoch') == matches[0]['upf_epoch'] and matches[0]['upf_epoch']
              and state.get('smf_boot_epoch') == boot and isinstance(state.get('active_session_keys'),list),
              'UPF Pod, SMF selection or kernel identity changed')
        pin = dict(pod_uid=state['pod_uid'], native_upf_id=matches[0]['upf_id'], node_ip=matches[0]['node_ip'],
                   kernel_epoch=state['kernel_epoch'], smf_boot_epoch=boot, facility_id=state.get('facility_id'),
                   template_id=state.get('template_id'), node_id=state.get('node_id'))
        if state.get('ownership_scope') == 'pending-admissions':
            _need(state.get('native_node_ip') == pin['node_ip'] and pin['node_ip']
                  and pin['facility_id'] and pin['node_id'] and pin['template_id'] is None,
                  'Commissioned existing UPF placement or N4 identity changed')
        elif state.get('native_node_ip'):
            _need(state['native_node_ip'] == pin['node_ip'], 'Managed UPF N4 identity changed')
        return slot, pin, state

    def prepare(self, *, old_key, target_id, owner_id, operation_id, demand_id, valid_from, valid_until,
                expected_version=None, expected_target=None):
        old = _key(old_key)
        for value in (operation_id, owner_id, demand_id):
            required(value, 'replacement operation identity')
        slot, pin, state = self._read(old, target_id, owner_id)
        if expected_version is not None:
            _need(state.get('version') == expected_version, 'UPF version changed before replacement')
        if expected_target is not None:
            identity = ('pod_uid','native_upf_id','facility_id','node_id','smf_boot_epoch','kernel_epoch')
            if state.get('ownership_scope') == 'pending-admissions':
                _need(expected_target.get('ownership_scope') == 'pending-admissions'
                      and expected_target.get('target_id') == target_id and expected_target.get('template_id') is None
                      and expected_target.get('native_node_ip') == pin['node_ip'],
                      'Existing UPF differs from inspected target')
            else:
                _need(expected_target.get('ownership_scope') != 'pending-admissions', 'UPF ownership scope changed')
                identity += ('template_id',)
            _need(all(expected_target.get(k) and expected_target[k] == pin[k] for k in identity),
                  'UPF differs from deployed dependency')
        _need(len(slot) == 1 and slot[0]['session_key'] == old_key and
              slot[0]['upf_id'] != pin['native_upf_id'], 'Exact old session on another UPF required')
        nonce = sha256(json.dumps([old_key,target_id,owner_id,operation_id,demand_id],
                                  separators=(',',':')).encode()).hexdigest()
        admission = PendingAdmission(AdmissionIdentity(old.network_scope,old.supi,old.pdu_session_id,nonce),
                                     owner_id,pin['native_upf_id'],valid_from,valid_until)
        _need(admission.active(self.coordinator.clock()), 'Replacement validity expired')
        return dict(old_key=old_key, target_id=target_id, owner_id=owner_id, operation_id=operation_id,
                    demand_id=demand_id, nonce=nonce, admission=admission.to_dict(),
                    version=state.get('version'), ownership_scope=state.get('ownership_scope'), **pin,
                    service={field:slot[0][field] for field in ('sst','sd','dnn')})

    def _current(self, ticket):
        rows, pin, state = self._read(_key(ticket['old_key']), ticket['target_id'], ticket['owner_id'])
        _need(all(ticket[k] == v for k,v in pin.items()) and
              ('ownership_scope' not in ticket or ticket['ownership_scope'] == state.get('ownership_scope')),
              'Pinned replacement target changed')
        return rows, state

    def _writer(self, guard):
        _need(callable(self.writer_fence) and callable(self.dispatch_guard), 'Commissioned replacement writer required')
        api = copy(self.coordinator.api)
        api.commissioned_writer_fence = self.writer_fence
        def check(method, path, payload):
            self.dispatch_guard()
            guard(method,path,payload)
        api.mutation_guard = check
        return PendingAdmissionCoordinator(api, clock=self.coordinator.clock,
            maximum_read_age_seconds=self.coordinator.maximum_read_age_seconds)

    def install(self, ticket):
        pending = PendingAdmission.from_dict(ticket['admission'])
        operation = ticket['operation_id']
        def guard(method,path,payload):
            _need(method == 'POST' and path == self.coordinator.api.prefix
                  and payload == pending.to_native_request(operation,'absent'), 'Unexpected admission dispatch')
            _need(not self._current(ticket)[0], 'Old PDU slot must be empty before admission')
        _need(not self._current(ticket)[0], 'Old PDU slot must be empty before admission')
        if self.coordinator.api.inspect(ticket['nonce']) is not None:
            handle = self.coordinator.recover_installation(pending, operation, ticket['smf_boot_epoch'])
        else:
            handle = self._writer(guard).install(pending, operation)
        _need(handle.native_boot_epoch == ticket['smf_boot_epoch'], 'SMF restarted during registration')
        return handle.to_dict()

    def _handle(self, ticket, installation):
        handle = AdmissionInstallation.from_dict(installation)
        _need(handle.admission.to_dict() == ticket['admission'] and handle.operation_id == ticket['operation_id']
              and handle.native_boot_epoch == ticket['smf_boot_epoch'], 'Replacement installation mismatch')
        return handle

    def confirm(self, ticket, installation, new_key):
        rows, state = self._current(ticket)
        handle = self._handle(ticket, installation)
        bound = self.coordinator.read_binding(handle)
        _need(len(rows) == 1 and new_key != ticket['old_key'] and rows[0]['session_key'] == new_key
              and all(rows[0][k] == v for k,v in ticket['service'].items())
              and bound and bound.session_key == new_key and bound.upf_id == rows[0]['upf_id']
              and bound.upf_node_ip == rows[0]['upf_node_ip'] == ticket['node_ip']
              and new_key in state['active_session_keys'] and ticket['old_key'] not in state['active_session_keys'],
              'New session lacks matching nonce, service and UPF path readback')
        return {**{k:ticket[k] for k in ('old_key','target_id','native_upf_id','pod_uid','demand_id','owner_id',
                                         'operation_id','nonce','smf_boot_epoch')},
                'new_key':new_key,'installation_version':handle.native_version,
                'evidenceRef':'native-smf-session-admission/'+ticket['nonce']+'/'+handle.native_version}

    def current_binding(self, ticket, installation):
        """Read a replacement during activation before the traffic restart checkpoint."""
        handle = self._handle(ticket, installation)
        bound = self.coordinator.read_binding(handle)
        return self.confirm(ticket,installation,bound.session_key) if bound else None

    def close(self, ticket, installation=None):
        state = self.coordinator.api.inspect(ticket['nonce'])
        if state is None:
            _need(installation is None, 'Previously confirmed admission disappeared')
            return {'status':'absent'}
        handle = (self._handle(ticket, installation) if installation is not None else
                  self.coordinator.recover_for_release(PendingAdmission.from_dict(ticket['admission']),
                                                       ticket['operation_id'],ticket['smf_boot_epoch']))
        def guard(method,path,payload):
            _need(method == 'POST' and path == self.coordinator.api.prefix+'/'+ticket['nonce']+'/release'
                  and payload == dict(ownerId=ticket['owner_id'],operationId=ticket['operation_id'],
                                      expectedVersion=state.version), 'Unexpected admission release')
        closed = self._writer(guard).release(handle,state.version)
        return dict(status=closed.status,version=closed.version,nonce=ticket['nonce'])
