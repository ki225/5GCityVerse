"""Maintain UPF lifecycle registry entries through removal."""
from backend.onprem.domain.intents.action_contracts import UpfEvidenceRoute
import json
from copy import copy, deepcopy
from concurrent.futures import ThreadPoolExecutor
from backend.onprem.core.errors import ActuationBlocked
from backend.onprem.domain.intents.contracts import timestamp
from backend.onprem.domain.intents.contracts import spaced_json_digest as _hash
from backend.onprem.domain.intents.action_contracts import ActiveUpfBinding
from backend.onprem.domain.intents.action_contracts import CommissionedUpfObservation
from backend.onprem.domain.intents.action_contracts import CommissionedUpfSlot
from backend.onprem.domain.intents.action_contracts import RegistrySnapshot
from backend.onprem.runtime.resources.upf_control import _RegistryPodReadClient
from backend.onprem.runtime.resources.upf_control import _fresh
from backend.onprem.domain.intents.action_contracts import _upf_name


class _UpfRegistryMixin:
    def _pod(self, target):
        pin=self.existing_targets.get(target)
        name=_upf_name(target) if pin is None else pin['pod_name']
        rows = self.client.call('get','pods','--field-selector','metadata.name='+name,'-o','json')['items']
        if rows == []:
            return None
        if len(rows) != 1:
            raise ActuationBlocked('Exact native Pod identity required')
        value = rows[0]
        if (value.get('metadata',{}).get('name') != name or not value['metadata'].get('uid')
                or (pin is not None and value['metadata']['uid']!=pin['pod_uid'])):
            raise ActuationBlocked('Exact native Pod identity required')
        native_pin=self._record(target).get('native_pin')
        if native_pin and value['metadata']['uid']!=native_pin['pod_uid']:
            raise ActuationBlocked('Pinned UPF Pod incarnation changed')
        return value

    def _smf(self, target):
        pin=self.existing_targets.get(target)
        native_target=target if pin is None else pin['smf_target_id']
        value = self.smf.read(native_target)
        census=value.get('census_revision')
        if (value.get('source') != 'native-smf-upf/v1' or value.get('target_id') != native_target
                or value.get('complete') is not True or not ((type(census) is int and census>=0) or (isinstance(census,str) and census))
                or not value.get('version') or not _fresh(value.get('observed_at'),self.clock())
                or not isinstance(value.get('active_session_keys'),list)
                or not isinstance(value.get('active_pfcp_seids'),list)
                or not isinstance(value.get('inflight_session_keys'),list)):
            raise ActuationBlocked('Fresh exact native SMF topology and session evidence required')
        if value.get('registered') is True:
            address=pin['node_ip'] if pin is not None else self._upf_config(self.by_target[target][1].get('configmaps',()))['pfcp']['addr']
            if (value.get('node_ip') != address or (pin is not None and value.get('target_upf_id')!=pin['native_upf_id'])):
                raise ActuationBlocked('SMF topology N4 identity differs from pinned UPF')
        elif pin is not None:
            raise ActuationBlocked('Commissioned existing UPF absent from native SMF topology')
        incarnation=self._record(target).get('native_pin')
        if incarnation and value.get('smf_boot_epoch',value.get('boot_epoch'))!=incarnation['smf_boot_epoch']:
            raise ActuationBlocked('Pinned native SMF incarnation changed')
        if incarnation and value.get('registered') is True:
            if (value.get('target_upf_id')!=incarnation['native_upf_id']
                    or value.get('node_ip')!=incarnation['native_node_ip']
                    or value.get('smf_boot_epoch',value.get('boot_epoch'))!=incarnation['smf_boot_epoch']
                    or value.get('owner_id')!=incarnation['owner_id']):
                raise ActuationBlocked('Pinned native UPF incarnation changed')
            record=self._record(target)
            if value.get('operation_id') not in {incarnation.get('last_operation_id',incarnation['registration_operation_id']),record['operation_id']}:
                raise ActuationBlocked('Pinned native UPF operation changed')
        return value

    def _confirm_retired_scope(self,target,record):
        # Exact current command, not a state name or a historical receipt scan.
        restored=record.get('restoration_complete') is True
        authority=record.get('restored_by',{}) if restored else record
        owner,operation=authority.get('owner_id'),authority.get('operation_id')
        if (not owner or not operation or record.get('resources') or record.get('busy')
                or record.get('recovery_required') or record.get('deletion_phase')
                or record.get('deleting_uid') or record.get('restore_baseline')):
            raise ActuationBlocked('Unresolved UPF lifecycle cannot be omitted from physical scope')
        identifier=_hash([target,operation,'remove'])
        def command():
            return self.journal.command(identifier)
        terminal=command()
        if terminal is None or terminal[1]!='complete':
            raise ActuationBlocked('UPF absence requires its exact completed removal command')
        value=json.loads(terminal[2])
        if (value.get('accepted') is not True or value.get('target_id')!=target
                or value.get('operation_id')!=operation or value.get('cleanup_pending') is not False):
            raise ActuationBlocked('UPF terminal removal proof differs from current ownership')
        pod=self._pod(target);smf=self._smf(target);pin=record.get('native_pin')
        if (pod is not None or smf.get('registered') is not False or smf.get('accepting') is not False
                or any(smf[k] for k in ('active_session_keys','active_pfcp_seids','inflight_session_keys'))
                or smf.get('owner_id')!=owner or smf.get('operation_id')!=operation
                or (pin and (pin.get('owner_id')!=owner or
                    (smf.get('target_upf_id'),smf.get('node_ip'),smf.get('smf_boot_epoch',smf.get('boot_epoch')))!=
                    (pin['native_upf_id'],pin['native_node_ip'],pin['smf_boot_epoch'])))):
            raise ActuationBlocked('Retired UPF current native ownership or absence changed')
        closing=self._smf(target)
        fields=('version','registered','accepting','owner_id','operation_id','target_upf_id','node_ip',
                'smf_boot_epoch','boot_epoch','active_session_keys','active_pfcp_seids','inflight_session_keys')
        if (self._pod(target) is not None or self._record(target)!=record or command()!=terminal
                or any(closing.get(k)!=smf.get(k) for k in fields)
                or not _fresh(smf.get('observed_at'),self.clock())):
            raise ActuationBlocked('Retired UPF current absence proof changed during readback')

    def current_registry(self):
        """Authenticated producer port. No native writes, no second registry DB."""
        started=self.clock()
        client=_RegistryPodReadClient(self.client,self.client.call('get','pods','-o','json'))
        local=copy(self);local.client=client
        local.readback=copy(self.readback)
        if hasattr(local.readback,'client'):local.readback.client=client
        if getattr(local.readback,'path_reader',None) is not None:
            local.readback.path_reader=copy(local.readback.path_reader)
            local.readback.path_reader.client=client
        try:
            result=local._current_registry_capture(started)
        finally:
            # All workers have completed before the independent closing list.
            client.finish(self.client.call('get','pods','-o','json'))
        result.require_fresh(self.clock())
        return result

    def _current_registry_capture(self,started):
        rows=[]
        inventory_reader=getattr(self.smf,'active_inventory',None)
        if not callable(inventory_reader):raise ActuationBlocked('Complete native UPF census not configured')
        def census():
            value=inventory_reader()
            if (value.get('source')!='native-smf-active-sessions' or value.get('complete') is not True
                    or not value.get('smf_boot_epoch') or type(value.get('census_revision')) is not int
                    or not _fresh(value.get('observed_at'),self.clock()) or not isinstance(value.get('upfs'),list)
                    or len(value['upfs'])>64):
                raise ActuationBlocked('Complete fresh native UPF census required')
            identities=[]
            for item in value['upfs']:
                if not _fresh(item.get('observed_at'),self.clock()):raise ActuationBlocked('Native UPF census row stale')
                identities.append((item['node_ip'],item['upf_id'],item['upf_epoch']))
            if len({r[0] for r in identities})!=len(identities) or len({r[1] for r in identities})!=len(identities):
                raise ActuationBlocked('Ambiguous native UPF census')
            return value,sorted(identities)
        opening,opening_ids=census()
        # One SQLite read transaction captures the complete journal, including
        # unused slots. Each worker owns decoded copies and fresh connections;
        # native clients create per-call requests/subprocesses, not shared cursors.
        records=self.journal.records(self.by_target)
        entries=tuple((target,deepcopy(config),records[target]) for target,config in sorted(self.by_target.items()))
        def capture(entry):
            target,(template_id,template),record=entry
            existing=self.existing_targets.get(target)
            address=existing['node_ip'] if existing else self._upf_config(template.get('configmaps',()))['pfcp']['addr']
            pod_name=existing['pod_name'] if existing else target
            route=UpfEvidenceRoute(self.client.context,self.client.namespace,pod_name)
            slot=CommissionedUpfSlot(target,pod_name,address,template_id or '',target,
                evidence_route=route,ue_prefixes=tuple(template['ue_prefixes']) if template else ())
            pristine=dict(revision=0,owner_id=None,operation_id=None,resources=[],busy=None)
            if existing is None and record==pristine:
                return CommissionedUpfObservation(slot,'reserved'),record
            if existing is None and not record['resources'] and not record['busy']:
                self._confirm_retired_scope(target,record)
                return CommissionedUpfObservation(slot,'retired'),record
            pod=self._pod(target);smf=self._smf(target)
            if smf.get('registered') is not True:
                retiring=None
                if record.get('native_pin') and pod is not None:
                    # Unregistered but still-owned kernel resources must stay in
                    # cleanup scope; no registered/admission binding is invented.
                    kernel=self.readback.kernel(target,pod['metadata']['uid'])
                    pin=record['native_pin']
                    if (smf.get('registered') is not False or smf.get('owner_id')!=record['owner_id'] or smf.get('owner_id')!=pin['owner_id']
                            or smf.get('operation_id') not in {record['operation_id'],pin.get('last_operation_id')}
                            or (smf.get('target_upf_id'),smf.get('node_ip'),smf.get('smf_boot_epoch',smf.get('boot_epoch')))!=(
                                pin['native_upf_id'],pin['native_node_ip'],pin['smf_boot_epoch'])
                            or pod['metadata']['uid']!=pin['pod_uid']
                            or kernel.get('source')!='gtp5g-netlink' or kernel.get('upf')!=target
                            or kernel.get('available') is not True or kernel.get('errors')!=[]
                            or not isinstance(kernel.get('sessions'),list) or not isinstance(kernel.get('residuals'),list)
                            or kernel.get('epoch')!=pin.get('kernel_epoch') or not _fresh(kernel.get('observedAt'),self.clock())):
                        raise ActuationBlocked('Retiring UPF current native ownership or incarnation changed')
                    closing=self._smf(target);closing_pod=self._pod(target);latest=self._record(target)
                    if (closing_pod is None or closing_pod['metadata']!=pod['metadata']
                            or any(closing.get(k)!=smf.get(k) for k in ('version','target_upf_id','node_ip','registered',
                                'accepting','owner_id','operation_id','smf_boot_epoch','boot_epoch','active_session_keys',
                                'active_pfcp_seids','inflight_session_keys'))
                            or latest!=record
                            or not _fresh(smf.get('observed_at'),self.clock()) or not _fresh(kernel.get('observedAt'),self.clock())):
                        raise ActuationBlocked('Retiring UPF current native proof changed during readback')
                    retiring=ActiveUpfBinding(target,pin['pod_uid'],pin['native_upf_id'],address,
                        pin['smf_boot_epoch'],pin['kernel_epoch'],record['owner_id'],record['operation_id'],
                        record['revision'],_hash([record['revision'],pod['metadata']['uid'],pod['metadata'].get('resourceVersion'),smf['version'],pin['kernel_epoch']]),
                        min(started,smf['observed_at'],closing['observed_at'],timestamp(kernel['observedAt'])),False)
                return CommissionedUpfObservation(slot,'deploying' if not record.get('native_pin') else 'draining',
                    retiring,pod['metadata']['uid'] if pod else ''),record
            if pod is None:raise ActuationBlocked('Registered native UPF Pod missing')
            proof=self.readback.read(target,pod['metadata']['uid']);kernel=proof.get('kernel',{})
            if sorted(str(r['pfcpSeid']) for r in kernel.get('sessions',()))!=sorted(str(s) for s in smf['active_pfcp_seids']):
                raise ActuationBlocked('UPF registry SMF/kernel session census differs')
            self._pin_registered(target,record,smf,pod,kernel)
            pin=record.get('native_pin')
            epoch=kernel.get('epoch')
            if not epoch:raise ActuationBlocked('Registered UPF kernel identity missing')
            if existing:
                if smf.get('target_upf_id')!=existing['native_upf_id']:
                    raise ActuationBlocked('Existing native UPF incarnation changed')
                pin=dict(pod_uid=existing['pod_uid'],native_upf_id=existing['native_upf_id'],native_node_ip=address,
                    smf_boot_epoch=smf.get('smf_boot_epoch',smf.get('boot_epoch')),kernel_epoch=epoch)
            closing=self._smf(target);closing_pod=self._pod(target)
            if (closing_pod is None or closing_pod['metadata']['uid']!=pod['metadata']['uid']
                    or any(closing.get(k)!=smf.get(k) for k in ('version','target_upf_id','registered','accepting','owner_id','operation_id'))):
                raise ActuationBlocked('UPF registry changed during readback')
            latest=self._record(target)
            if latest['revision']!=record['revision']:raise ActuationBlocked('UPF registry owner revision changed')
            recovery=bool(record.get('recovery_required') or record['busy'])
            draining=bool(record.get('quiesced') or record.get('deletion_phase') or not smf.get('accepting'))
            ready=bool(not recovery and not draining and smf.get('pfcp_associated') is True
                and proof.get('path',{}).get('verified') is True
                and any(c.get('type')=='Ready' and c.get('status')=='True' for c in pod.get('status',{}).get('conditions',())))
            binding=ActiveUpfBinding(target,pin['pod_uid'],pin['native_upf_id'],address,pin['smf_boot_epoch'],epoch,
                record['owner_id'] or '',record['operation_id'] or '',record['revision'],
                _hash([record['revision'],pod['metadata']['uid'],pod['metadata'].get('resourceVersion'),smf['version'],epoch]),
                min(started,smf['observed_at'],timestamp(kernel['observedAt']),
                    proof['path']['observed_at'] if ready else started),ready)
            return CommissionedUpfObservation(slot,'recovery_required' if recovery else 'draining' if draining else 'registered',binding,
                native_registered=True),record
        captures=[];failures=[]
        with ThreadPoolExecutor(max_workers=min(4,max(1,len(entries)))) as pool:
            futures=[pool.submit(capture,entry) for entry in entries]
            for future in futures:
                try:captures.append(future.result())
                except Exception as error:failures.append(error)
        closing,closing_ids=census()
        if failures:raise failures[0]
        rows=[row for row,_ in captures]
        # Preserve all-target journal authority across the concurrent read.
        # Existing _pin_registered may seal a dynamic incarnation using its
        # original BEGIN IMMEDIATE/CAS; compare the resulting attested record.
        latest=self.journal.records(target for target,_,_ in entries)
        if any(latest[row.slot.target_id]!=record for row,record in captures):
            raise ActuationBlocked('UPF registry journal changed during complete readback')
        actual_ids=sorted((r.binding.native_node_ip,r.binding.native_upf_id,r.binding.kernel_epoch)
            for r in rows if r.native_registered)
        if (actual_ids!=opening_ids or opening_ids!=closing_ids
                or opening['smf_boot_epoch']!=closing['smf_boot_epoch']
                or any(r.binding.smf_boot_epoch!=opening['smf_boot_epoch'] for r in rows if r.native_registered)
                or opening['census_revision']!=closing['census_revision']):
            raise ActuationBlocked('Complete native UPF registry membership changed')
        snapshot=RegistrySnapshot(tuple(rows),min(started,opening['observed_at']))
        snapshot.require_fresh(self.clock())
        return snapshot

    def inspect(self, target):
        record, pod = self._record(target), self._pod(target)
        diagnostics=[]
        try:
            smf = self._smf(target)
        except Exception:
            smf = {}
            diagnostics.append('smf_readback_missing')
        native = {}
        if pod is not None and self.readback is not None:
            try:
                native = self.readback.read(target,pod['metadata']['uid'])
            except Exception:
                diagnostics.append('native_readback_missing')
        diagnostics.extend(code for code in native.get('diagnostics',()) if code in
            {'kernel_readback_missing','path_probe_failed','path_probe_missing','path_probe_permission_unavailable','kernel_epoch_changed'})
        kernel, path = native.get('kernel',{}), native.get('path',{})
        pinned=record.get('native_pin',{})
        if pinned and kernel and pinned.get('kernel_epoch') not in (None,kernel.get('epoch')):
            raise ActuationBlocked('Pinned native UPF kernel incarnation changed')
        actual_seids = sorted(str(s['pfcpSeid']) for s in kernel.get('sessions',()))
        matched = bool(kernel) and bool(smf) and actual_seids == sorted(str(s) for s in smf['active_pfcp_seids'])
        absent_and_drained = (pod is None and bool(smf) and smf.get('registered') is False
            and smf['active_session_keys'] == [] and smf['active_pfcp_seids'] == [] and smf['inflight_session_keys'] == [])
        ready = pod is not None and any(c.get('type') == 'Ready' and c.get('status') == 'True'
            for c in pod.get('status',{}).get('conditions',()))
        meta = {} if pod is None else pod['metadata']
        admission_handles=record.get('admission_installations',[])
        admissions_closed=not admission_handles
        admissions_installed,bindings_complete,bound_session_keys=False,False,[]
        if admission_handles and self.admissions is not None:
            try:
                from backend.onprem.domain.intents.admission_contracts import AdmissionInstallation
                handles=tuple(AdmissionInstallation.from_dict(v) for v in admission_handles)
                states=tuple(self.admissions.api.inspect(h.admission.identity.nonce) for h in handles)
                if any(s is None or s.status not in {'registered','selected','bound'} for s in states):
                    raise ActuationBlocked('Admission is no longer installed')
                batch=self.admissions.read_bindings(handles)
                admissions_installed=True
                bindings_complete=batch.complete
                bound_session_keys=list(batch.session_keys)
            except Exception:
                pass
            try:
                admissions_closed=True
                for handle in handles:
                    state=self.admissions.api.inspect(handle.admission.identity.nonce)
                    self.admissions._verify_state(handle.admission,state)
                    if (state.status!='cancelled' or state.boot_epoch!=handle.native_boot_epoch
                            or state.operation_id!=handle.operation_id or state.registered_at!=handle.native_registered_at):
                        admissions_closed=False
                        break
            except Exception:
                admissions_closed=False
        cleanup_pending=bool(record.get('busy') and record.get('deletion_phase'))
        deployment=self.journal.deployment_status(target)
        restored=bool(record.get('restoration_complete') and not record['busy']
            and not record['resources'] and absent_and_drained and record['owner_id'] is None)
        template = self.by_target[target][1] or {}
        template_labels = template.get('pod', {}).get('metadata', {}).get('labels', {})
        return dict(source='native-upf-controller',target_id=target,
            commissioned_facility_id=template_labels.get('cityverse.io/compute-site-id'),
            facility_id=(meta.get('labels') or {}).get('cityverse.io/compute-site-id'),
            diagnostics=sorted(set(diagnostics)),
            version=_hash([record['revision'],meta.get('uid'),meta.get('resourceVersion'),smf.get('version'),kernel.get('epoch')]),
            exists=pod is not None or cleanup_pending,pod_exists=pod is not None,cleanup_pending=cleanup_pending,
            owner_id=record['owner_id'],operation_id=record['operation_id'],
            deployment_state=None if deployment is None else deployment[0],
            installation_pending=deployment is not None and deployment[0] in {'queued','running'},
            deployment_phase=record.get('deployment_phase'),recovery_required=record.get('recovery_required',False),
            template_id=record.get('template_id'),node_id=None if pod is None else pod['spec'].get('nodeName'),
            ready=ready,pfcp_associated=smf.get('pfcp_associated') is True and bool(kernel),
            path_verified=path.get('verified') is True, smf_selected=smf.get('registered') is True and smf.get('accepting') is True,
            accepting=smf.get('accepting'),active_session_keys=smf.get('active_session_keys') if matched or absent_and_drained else None,
            receiver_bytes_by_session=path.get('receiver_bytes_by_session',{}),
            placement_capacity_verified=self._placement_available(target),
            pod_uid=meta.get('uid'),kernel_epoch=kernel.get('epoch'),journal_revision=record['revision'],
            native_upf_id=smf.get('target_upf_id'),native_node_ip=smf.get('node_ip'),admission_handles=deepcopy(admission_handles),
            smf_boot_epoch=smf.get('smf_boot_epoch',smf.get('boot_epoch')),
            admissions_installed=admissions_installed,bindings_complete=bindings_complete,bound_session_keys=bound_session_keys,
            admissions_closed=admissions_closed,selection_closed=(admissions_closed if target in self.existing_targets else smf.get('accepting') is False),
            ownership_scope='pending-admissions' if target in self.existing_targets else 'managed-nf',
            nf_owner_id=smf.get('owner_id'),
            restored=restored,restoration_pending=bool(record.get('restore_baseline')) and not restored,
            restoration_owner_id=record.get('restoration_owner_id'),
            restoration_operation_id=record.get('restoration_operation_id'),
            existing_baseline_restored=record.get('existing_baseline_restored'),
            service_effect_verified=False)

    def _placement_available(self, target):
        if target in self.existing_targets:
            return False
        _, template = self.by_target[target]
        return any(self._capacity(node,template,raise_error=False) for node in template['node_ids'])

    def calibration_readback(self,target):
        """Authenticated read only; never register/deploy or create a journal row."""
        from backend.onprem.runtime.resources.upf_control import placement_description
        if target in self.existing_targets or target not in self.by_target:
            raise ActuationBlocked('New commissioned deployment target required')
        template_id,template=self.by_target[target]
        return placement_description(target,template_id,template,self.client,self._capacity,clock=self.clock)

from threading import Thread
import time


class _UpfRemovalMixin:
    def prepare_drain(self,target,**authority):
        """Close only owned future admissions; active PDU sessions remain intact."""
        def close(record):
            if record.get('admission_installations'):
                if self.admissions is None:
                    raise ActuationBlocked('Native admission cancellation unavailable')
                from backend.onprem.domain.intents.admission_contracts import AdmissionInstallation
                for value in record['admission_installations']:
                    handle=AdmissionInstallation.from_dict(value)
                    state=self.admissions.api.inspect(handle.admission.identity.nonce)
                    if state is None:
                        raise ActuationBlocked('Native owned admission disappeared')
                    self.admissions.release(handle,state.version)
            if target not in self.existing_targets:
                smf=self._smf(target)
                self.smf.selection(target,accepting=False,**(authority|{'expected_version':smf['version']}))
                observed=self._smf(target)
                if (observed.get('accepting') is not False or observed.get('owner_id')!=authority['owner_id']
                        or observed.get('operation_id')!=authority['operation_id']):
                    raise ActuationBlocked('Native selection closure not confirmed')
                if record.get('native_pin'):
                    record['native_pin']['last_operation_id']=observed['operation_id']
            record['quiesced']=True
        result=self._execute('quiesce',target,{},authority,close)
        actual=self.inspect(target)
        return result|dict(admissions_closed=actual['admissions_closed'],selection_closed=actual['selection_closed'],
            native_ues_gone=False,ownership_scope=actual['ownership_scope'])

    def assign(self, target, session_keys=(), *, mode, pending_admissions=(), **authority):
        from backend.onprem.domain.intents.admission_contracts import PendingAdmission
        from backend.onprem.domain.intents.admission_contracts import SessionAssignment
        pending=tuple(PendingAdmission.from_dict(p) for p in pending_admissions)
        assignment=SessionAssignment(target,mode,pending,tuple(session_keys))
        if mode != 'new_sessions' or not self.capabilities()['assign_sessions']:
            raise ActuationBlocked('Exact new-session admission required; migration is unsupported')
        def admit(record):
            smf = self._smf(target)
            if not smf.get('target_upf_id') or not smf.get('accepting'):
                raise ActuationBlocked('Fresh native selected UPF identity required')
            assignment.validate_authority(owner_id=authority['owner_id'],
                native_target_upf_id=smf['target_upf_id'],now=self.clock())
            record.setdefault('admission_installations',[])
            for admission in pending:
                handle=self.admissions.install(admission,authority['operation_id'])
                record['admission_installations'].append(handle.to_dict())
                self._save(target,record)
        return self._execute('assign',target,dict(session_keys=session_keys,mode=mode,
            pending_admissions=pending_admissions),authority,admit)

    def _drained(self, target):
        smf = self._smf(target)
        pod = self._pod(target)
        if (smf.get('accepting') is not False or smf['active_session_keys'] != []
                or smf['active_pfcp_seids'] != [] or smf['inflight_session_keys'] != []):
            raise ActuationBlocked('UPF still accepts or carries active/inflight sessions')
        if pod is not None:
            proof = self.readback.read(target,pod['metadata']['uid'])
            if proof['kernel'].get('sessions') != []:
                raise ActuationBlocked('Native UPF kernel still carries sessions')
        return smf

    def _start_removal_finalizer(self,target,identifier):
        with self._workers_lock:
            previous=self._workers.get(target)
            if previous is not None and previous.is_alive():
                return
            worker=Thread(target=self._finish_removal,args=(target,identifier),daemon=True,
                name='upf-removal-'+target)
            self._workers[target]=worker
            worker.start()

    def _finish_removal(self,target,identifier):
        deadline=time.monotonic()+self.removal_timeout
        try:
            record=self._record(target)
            pod_resource=next((r for r in record['resources'] if r['kind']=='Pod'),None)
            while True:
                pod=self._pod(target)
                if pod is None:
                    break
                if pod_resource is None or pod['metadata']['uid']!=pod_resource['uid']:
                    raise ActuationBlocked('Pod identity changed during deletion')
                if time.monotonic()>=deadline:
                    raise ActuationBlocked('Pod deletion did not finish within its deadline')
                time.sleep(.05)
            self._drained(target)
            record=self._record(target)
            if record['busy']!=identifier:
                raise ActuationBlocked('Removal owner changed')
            record['resources']=[r for r in record['resources'] if r['kind']!='Pod']
            self._save(target,record)
            for resource in reversed(record['resources'][:]):
                replay=(record.get('deletion_phase')=='configmap_delete_started'
                    and record.get('deleting_uid')==resource['uid'])
                if not replay:
                    record.update(deletion_phase='configmap_delete_started',deleting_uid=resource['uid'])
                    self._save(target,record)
                    self._delete(resource,record)
                # A restarted worker reads the prior outcome instead of replaying DELETE.
                while True:
                    rows=self.client.call('get','configmaps','--field-selector','metadata.name='+resource['name'],'-o','json')['items']
                    if not rows:
                        break
                    if len(rows)!=1 or rows[0]['metadata']['uid']!=resource['uid']:
                        raise ActuationBlocked('ConfigMap identity changed during deletion')
                    if time.monotonic()>=deadline:
                        raise ActuationBlocked('ConfigMap deletion outcome requires recovery')
                    time.sleep(.05)
                record['resources']=[r for r in record['resources'] if r['uid']!=resource['uid']]
                self._save(target,record)
            self.journal.finish_removal(target,identifier)
        except Exception:
            self.journal.mark_removal_recovery(target,identifier,immediate=False)

    def _mark_removal_recovery(self,target,identifier):
        self.journal.mark_removal_recovery(target,identifier)

    def _removal_phase(self,target,record,phase,**changes):
        """CAS a bounded phase before native I/O; never hold its transaction over I/O."""
        current=self.journal.removal_phase(target,record,phase,**changes)
        record.clear();record.update(current)

    @staticmethod
    def _removal_lineage(smf):
        return {key:smf.get(key) for key in ('target_upf_id','node_ip','owner_id','incarnation')}

    def _continue_native_removal(self,target,identifier,record):
        """Advance untouched phases only after readback proves any unknown prior write."""
        if record.get('busy')!=identifier:
            raise ActuationBlocked('Removal ownership changed')
        authority=dict(owner_id=record['owner_id'],operation_id=record['operation_id'])
        smf=self._drained(target)
        phase=record.get('removal_native_phase')
        if phase is None:
            before=dict(version=smf['version'],operation_id=smf.get('operation_id'),
                smf_boot_epoch=smf.get('smf_boot_epoch',smf.get('boot_epoch')),
                lineage=self._removal_lineage(smf))
            if (smf.get('registered') is not True or smf.get('owner_id')!=authority['owner_id']):
                raise ActuationBlocked('Owned registered UPF required before removal transfer')
            self._removal_phase(target,record,'transfer_started',removal_precondition=before)
            # Even a nonaccepting selection needs an explicit CAS transfer to the
            # NEW remove operation: native unregister requires SAME current op.
            self.smf.selection(target,accepting=False,**(authority|{'expected_version':smf['version']}))
            smf=self._drained(target)
            phase='transfer_started'
        before=record['removal_precondition']
        if phase=='transfer_started':
            if (smf.get('registered') is not True or smf.get('operation_id')!=authority['operation_id']
                    or self._removal_lineage(smf)!=before['lineage']
                    or smf.get('smf_boot_epoch',smf.get('boot_epoch'))!=before['smf_boot_epoch']
                    or smf['version']==before['version']):
                raise ActuationBlocked('Uncertain selection transfer requires readback; no replay')
            pin=deepcopy(record.get('native_pin'))
            if pin is None:raise ActuationBlocked('Removal native registration pin missing')
            pin['last_operation_id']=authority['operation_id']
            self._removal_phase(target,record,'transfer_confirmed',native_pin=pin,
                removal_confirmed_version=smf['version'],recovery_required=False)
            phase='transfer_confirmed'
        if phase=='transfer_confirmed':
            smf=self._drained(target)
            if (smf.get('registered') is not True or smf.get('operation_id')!=authority['operation_id']
                    or self._removal_lineage(smf)!=before['lineage']
                    or smf['version']!=record['removal_confirmed_version']):
                raise ActuationBlocked('Selection transfer changed before unregister')
            self._removal_phase(target,record,'unregister_started')
            self.smf.unregister(target,**(authority|{'expected_version':smf['version']}))
            smf=self._drained(target)
            phase='unregister_started'
        if phase=='unregister_started':
            if (smf.get('registered') is not False or smf.get('operation_id')!=authority['operation_id']
                    or self._removal_lineage(smf)!=before['lineage']
                    or smf.get('smf_boot_epoch',smf.get('boot_epoch'))!=before['smf_boot_epoch']
                    or smf['version']==record['removal_confirmed_version']):
                raise ActuationBlocked('Uncertain unregister requires tombstone readback; no replay')
            self._removal_phase(target,record,'unregistered_confirmed',removal_tombstone_version=smf['version'],recovery_required=False)
            phase='unregistered_confirmed'
        if phase!='unregistered_confirmed':
            raise ActuationBlocked('Unknown removal phase')
        smf=self._drained(target)
        if (smf.get('registered') is not False or smf.get('operation_id')!=authority['operation_id']
                or self._removal_lineage(smf)!=before['lineage']
                or smf.get('smf_boot_epoch',smf.get('boot_epoch'))!=before['smf_boot_epoch']
                or smf['version']!=record['removal_tombstone_version']):
            raise ActuationBlocked('Native removal tombstone changed before Pod deletion')
        # Persist before sending DELETE so process death cannot cause a blind replay.
        pod_resource=next((r for r in record['resources'] if r['kind']=='Pod'),None)
        if pod_resource is None:raise ActuationBlocked('Owned Pod creation identity is missing')
        self._removal_phase(target,record,phase,deletion_phase='pod_delete_started')
        self._delete(pod_resource,record)
        self._removal_phase(target,record,phase,deletion_phase='pod_delete_requested')
        self._start_removal_finalizer(target,identifier)
        return dict(accepted=True,target_id=target,operation_id=authority['operation_id'],
            cleanup_pending=True,service_effect_verified=False)

    def remove(self, target, **authority):
        identifier,record,cached=self._reserve('remove',target,{},authority)
        if record is None:
            return cached
        try:
            if record.get('admission_installations'):
                if self.admissions is None:
                    raise ActuationBlocked('Native admission cancellation is unavailable')
                from backend.onprem.domain.intents.admission_contracts import AdmissionInstallation
                for value in record['admission_installations']:
                    handle=AdmissionInstallation.from_dict(value)
                    state=self.admissions.api.inspect(handle.admission.identity.nonce)
                    if state is None:
                        raise ActuationBlocked('Native admission disappeared during drain')
                    self.admissions.release(handle,state.version)
            return self._continue_native_removal(target,identifier,record)
        except Exception:
            self._mark_removal_recovery(target,identifier)
            raise ActuationBlocked('Native UPF removal requires readback/recovery') from None

    def restore(self, target, before, **authority):
        # Restore targets are read from this controller's journal, never trusted from HTTP.
        record = self._record(target)
        if target in self.existing_targets:
            return self._restore_commissioned_admissions(target,before,record,authority)
        self.journal.assert_deployment_settled(target)
        restored_by={'owner_id':authority.get('owner_id'),'operation_id':authority.get('operation_id')}
        if (record['owner_id'] is None and record.get('restored_by')==restored_by
                and before.get('exists') is False and not record['resources'] and self._pod(target) is None):
            self._drained(target)
            return dict(restored=True,accepted=True,target_id=target,service_effect_verified=False)
        if record['owner_id'] != authority.get('owner_id'):
            raise ActuationBlocked('Restore owner changed')
        if before.get('exists') is True:
            return self._restore_existing(target,before,record,authority)
        if (before.get('exists') is not False or before.get('owner_id') is not None
                or before.get('node_id') is not None or before.get('active_session_keys') != []
                or before.get('accepting') is not False):
            raise ActuationBlocked('Existing UPF restoration requires explicit native topology compensation')
        if any(r['operation_id'] != authority.get('operation_id') for r in record['resources']):
            raise ActuationBlocked('Compensation cannot remove resources created by another operation')
        if self.inspect(target)['version'] != authority.get('expected_version'):
            raise ActuationBlocked('Compensation native version changed')
        if record.get('restore_baseline'):
            if (record.get('restoration_owner_id')!=authority['owner_id']
                    or record.get('restoration_operation_id')!=authority['operation_id']):
                raise ActuationBlocked('Another restoration owns this UPF')
            if record['busy'] and record.get('deletion_phase'):
                self._start_removal_finalizer(target,record['busy'])
                return dict(accepted=True,pending=True,restored=False,target_id=target,service_effect_verified=False)
        if not record['resources'] and not record['busy'] and self._pod(target) is None:
            self._drained(target)
            self.journal.complete_absent_restoration(target,record,authority,restored_by)
            return dict(restored=True,accepted=True,target_id=target,service_effect_verified=False)
        if record['busy']:
            if record.get('deletion_phase'):
                raise ActuationBlocked('Another removal already owns this UPF')
            # Resume compensation only after independently re-reading every created UID.
            if not record['resources']:
                raise ActuationBlocked('Uncertain creation has no journaled UID; operator recovery required')
            for resource in record['resources']:
                self._owned(resource,record)
            self._drained(target)
        self.journal.prepare_restoration(target,record,authority)
        authority=authority|{'expected_version':self.inspect(target)['version']}
        result = self.remove(target,**authority)
        actual = self.inspect(target)
        return result|{'restored':actual['restored'],'pending':not actual['restored']}

    def _restore_commissioned_admissions(self,target,before,record,authority):
        pin=self.existing_targets[target]
        if self._pod(target) is None:
            raise ActuationBlocked('Commissioned existing Pod is absent')
        self._smf(target)
        if (before.get('exists') is not True or before.get('ownership_scope')!='pending-admissions'
                or before.get('pod_uid')!=pin['pod_uid'] or before.get('native_upf_id')!=pin['native_upf_id']
                or before.get('owner_id') is not None or before.get('admission_handles')):
            raise ActuationBlocked('Exact unowned commissioned admission baseline required')
        if (record.get('owner_id') is None and record.get('existing_baseline_restored')==_hash(before)
                and record.get('restoration_owner_id')==authority.get('owner_id')
                and record.get('restoration_operation_id')==authority.get('operation_id')):
            return dict(restored=True,accepted=True,target_id=target,service_effect_verified=False)
        if record.get('owner_id')!=authority.get('owner_id') or record.get('operation_id')!=authority.get('operation_id'):
            raise ActuationBlocked('Commissioned admission lease owner changed')
        if self.inspect(target)['version']!=authority.get('expected_version'):
            raise ActuationBlocked('Commissioned admission version changed')
        from backend.onprem.domain.intents.admission_contracts import AdmissionInstallation
        handles=tuple(AdmissionInstallation.from_dict(v) for v in record.get('admission_installations',()))
        owned={(h.admission.identity.supi,str(h.admission.identity.pdu_session_id)) for h in handles}
        native=self._smf(target)
        for key in (*native['active_session_keys'],*native['inflight_session_keys']):
            try:
                identity=json.loads(key)
                if len(identity)!=4 or not isinstance(identity,list):
                    raise ValueError()
                if (identity[1],str(identity[2])) in owned:
                    raise ActuationBlocked('Owned session must disappear before final admission restoration')
            except (ValueError,TypeError,IndexError):
                raise ActuationBlocked('Canonical native session census required') from None
        for handle in handles:
            state=self.admissions.api.inspect(handle.admission.identity.nonce)
            if state is None:
                raise ActuationBlocked('Native owned admission disappeared')
            self.admissions.release(handle,state.version)
        # This journal lease owns nonces only. Native Pod/topology/selection is
        # never patched, claimed, unregistered or deleted for existing targets.
        self.journal.restore_admission_owner(target,before,record,authority)
        return dict(restored=True,accepted=True,target_id=target,service_effect_verified=False)

    def _restore_existing(self,target,before,record,authority):
        """Undo assignment/selection on this exact managed Pod, never remove it."""
        pod=next((r for r in record['resources'] if r['kind']=='Pod'),None)
        if (before.get('source')!='native-upf-controller' or pod is None
                or before.get('pod_uid')!=pod['uid'] or before.get('owner_id')!=authority['owner_id']
                or before.get('operation_id')!=authority['operation_id']
                or before.get('template_id')!=record.get('template_id') or before.get('node_id')!=record.get('node_id')
                or type(before.get('accepting')) is not bool or before.get('admission_handles')):
            raise ActuationBlocked('Exact owned managed baseline required; consumed admissions cannot be recreated')
        if self.inspect(target)['version']!=authority.get('expected_version'):
            raise ActuationBlocked('Existing baseline compensation version changed')
        self._owned(pod,record)
        def restore_policy(current):
            if current.get('admission_installations'):
                if self.admissions is None:
                    raise ActuationBlocked('Owned admission restoration unavailable')
                from backend.onprem.domain.intents.admission_contracts import AdmissionInstallation
                for value in current['admission_installations']:
                    handle=AdmissionInstallation.from_dict(value)
                    state=self.admissions.api.inspect(handle.admission.identity.nonce)
                    if state is None:
                        raise ActuationBlocked('Owned native admission disappeared')
                    self.admissions.release(handle,state.version)
                current['admission_installations']=[]
            smf=self._smf(target)
            if smf.get('accepting')!=before['accepting']:
                self.smf.selection(target,accepting=before['accepting'],**(authority|{'expected_version':smf['version']}))
            native=self._smf(target)
            if native.get('accepting')!=before['accepting'] or native.get('owner_id')!=authority['owner_id']:
                raise ActuationBlocked('Native selection baseline restoration unconfirmed')
            current.update(existing_baseline_restored=_hash(before),restoration_owner_id=authority['owner_id'],
                restoration_operation_id=authority['operation_id'])
        if record.get('existing_baseline_restored')!=_hash(before):
            self._execute('restore-existing-'+_hash(before),target,{},authority,restore_policy)
        actual=self.inspect(target)
        fields=('exists','owner_id','operation_id','accepting','node_id','template_id','pod_uid')
        restored=all(actual.get(k)==before.get(k) for k in fields) and not actual.get('admission_handles')
        return dict(restored=restored,pending=False,accepted=restored,target_id=target,service_effect_verified=False)
