"""Read commissioned UPF placement and PDU ownership from native controller evidence."""
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from dataclasses import replace
from ipaddress import IPv4Interface
import json

from backend.onprem.domain.intents.contracts import ServiceIntent, SessionKey
from backend.onprem.runtime.ue.latency_rules import UpfNode


class PlacedUpfs:
    def __init__(self, targets, inspect, cohort_reader, existing=None):
        self.cohort_reader = cohort_reader
        self.targets = targets
        self.inspect = inspect
        self.existing = existing or {}
        self.by_pod = {self.existing[name]['pod_name'] if name in self.existing else name: name
                       for name in targets}
        if len(self.by_pod) != len(targets):
            raise EvidenceIntegrityFault('Ambiguous commissioned UPF Pod')

    def _binding(self, name, pod):
        facility, template, node = self.targets[name]
        row = self.inspect(name)
        meta = pod['metadata']
        pin = self.existing.get(name)
        if pin is not None:
            if not (row.get('ownership_scope') == 'pending-admissions' and meta['uid'] == pin['pod_uid']
                    and meta['name'] == pin['pod_name'] and row.get('native_upf_id') == pin['native_upf_id']
                    and row.get('native_node_ip') == pin['node_ip']):
                raise EvidenceConflict('Existing UPF identity changed for ' + name)
        elif row.get('commissioned_facility_id') != facility:
            raise EvidenceConflict('UPF facility differs from the commissioned template')
        if not (row.get('source') == 'native-upf-controller' and row.get('target_id') == name
                and row.get('pod_uid') and row['pod_uid'] == meta.get('uid')
                and row.get('facility_id') == facility
                and meta.get('labels', {}).get('cityverse.io/compute-site-id') == facility
                and row.get('node_id') == node == pod['spec'].get('nodeName')
                and row.get('template_id') == template and not meta.get('deletionTimestamp')
                and row.get('exists') is True and row.get('ready') is True
                and row.get('path_verified') is True and row.get('pfcp_associated') is True
                and isinstance(row.get('active_session_keys'), list)):
            raise EvidenceUnavailable('UPF placement or session evidence unavailable for ' + name)
        networks = json.loads(meta['annotations']['k8s.v1.cni.cncf.io/network-status'])
        if pin is not None:
            n4 = [str(IPv4Interface(ip).ip) for net in networks if net.get('interface') == 'n4'
                  for ip in net.get('ips', ())]
            if n4 != [pin['node_ip']]:
                raise EvidenceConflict('Existing UPF N4 attachment differs from its native pin')
        (address,) = [ip for net in networks if net.get('interface') == 'n3' for ip in net['ips']]
        slice_id = meta.get('labels', {}).get('cityverse.io/slice')
        allowed = {pin['container']} if pin else {'upf', 'upf-' + str(slice_id)}
        (container,) = [c['name'] for c in pod['spec']['containers'] if c['name'] in allowed]
        return facility, container, str(IPv4Interface(address).ip), row['active_session_keys']

    def topology(self, commission, topology, pods):
        sites = commission.compiled['city']['sites']
        placed, serving, session_keys = {}, {}, {}
        bound_ids = {b.supi: b.ue_id for b in commission.bindings}
        for pod in pods.get('items', ()):
            pod_name = pod['metadata']['name']
            name = self.by_pod.get(pod_name)
            if name is None:
                continue
            facility, container, address, keys = self._binding(name, pod)
            site = sites.get(facility, {})
            if site.get('tier') not in {'edge', 'distributed', 'central'} or len(site.get('position', ())) != 2:
                raise EvidenceIntegrityFault('Unknown commissioned UPF site ' + facility)
            placed[name] = UpfNode(name, pod_name, container, site['tier'], tuple(site['position']), address)
            for token in keys:
                session = SessionKey(*json.loads(token))
                if session.supi not in bound_ids:
                    continue
                ue_id = bound_ids[session.supi]
                keys_for_ue = session_keys.setdefault(ue_id, set())
                if session.token != token or serving.setdefault(ue_id, name) != name or token in keys_for_ue:
                    raise EvidenceIntegrityFault('Ambiguous UPF assignment for UE ' + session.supi)
                keys_for_ue.add(token)
        if session_keys:
            cohort = set(self.cohort_reader())
            if any(not keys.issubset(cohort) for keys in session_keys.values()):
                raise EvidenceConflict('UPF session key outside the current scenario cohort')
            # UE-level delay can represent one UPF per UE. A partial set of this UE's
            # established sessions proves neither the remainder's path nor its RTT.
            for token in cohort:
                ue_id = bound_ids.get(SessionKey(*json.loads(token)).supi)
                if ue_id in session_keys and token not in session_keys[ue_id]:
                    raise EvidenceUnavailable('Incomplete UPF session assignment for UE ' + ue_id)
        return replace(topology,
                       upfs=tuple(u for u in topology.upfs if u.upf_id not in placed) + tuple(placed.values()),
                       ues=tuple(replace(u, serving_upf_id=serving[u.ue_id],
                                         serving_session_keys=tuple(sorted(session_keys[u.ue_id])))
                                 if u.ue_id in serving else u for u in topology.ues))

    def owns(self, plan, pods):
        if plan.role != 'upf' or plan.pod not in self.by_pod:
            return False
        (pod,) = [p for p in pods.get('items', ()) if p['metadata']['name'] == plan.pod]
        _, container, _, _ = self._binding(self.by_pod[plan.pod], pod)
        return plan.container == container


def current_placement_cohort(context, replacement_reader=None):
    from backend.onprem.core.errors import RoundConflict
    from backend.onprem.domain.scenarios.managed_handoff import effective_cohort
    authority = context.round_ledger.authority
    current = authority.read()
    binding = (current.get('controlReceipt') or {}).get('nativeIntentBinding') or {}
    if not binding.get('nativeIntent'):
        raise EvidenceUnavailable('Current scenario intent binding unavailable for UPF assignment')
    intent = ServiceIntent.from_dict(binding['nativeIntent'])
    scope = current['roundId'], current['principalId']
    checked = authority.read_native_intent_binding(*scope, intent=intent)
    opening, producer = authority.iteration_context(*scope)
    if opening != current:
        raise EvidenceUnavailable('Scenario changed during UPF session readback')
    cohort = set(effective_cohort(checked, producer.get('managedHandoffBindings', ())))
    # The new PDU must get its delay before starting the new traffic job. The
    # attached journal proves its exact new key during this interval.
    rounds = (current.get('controlReceipt') or {}).get('rounds') or ()
    operations = rounds[-1].get('operations', {}) if rounds else {}
    for op_id, operation in operations.items():
        request = (operation.get('dispatch') or {}).get('request') or {}
        if (operation.get('state') not in {'in-flight','unknown'} or
                request.get('action') not in {'assign_sessions','reattach_ue'} or
                request['action'] == 'assign_sessions' and request.get('parameters',{}).get('mode') != 'reestablish'):
            continue
        try:
            record = authority.read_managed_handoff(*scope, op_id)
        except RoundConflict as exc:
            if str(exc) == 'scenario.managed_handoff_phase_changed':
                continue
            raise
        (previous,) = record['oldRows']
        (report,) = previous['workloadReports']
        old = report['binding']['sessionKey']
        if record['stage'] == 'traffic-stopped' and request['action'] == 'assign_sessions':
            evidence = record.get('evidence', {})
            if not evidence.get('installation'):
                continue
            ticket = evidence['ticket']
            if (ticket['old_key'],ticket['target_id'],ticket['operation_id'],ticket['owner_id'],ticket['demand_id']) != (
                    old,request['target_id'],op_id,request['owner_id'],previous['demandId']):
                raise EvidenceConflict('Pending replacement admission belongs to another demand or operation')
            if not callable(replacement_reader):
                raise EvidenceUnavailable('Native replacement admission source unavailable')
            proof = replacement_reader(ticket,evidence['installation'])
            if proof is None:
                continue
            new = proof['new_key']
        elif record['stage'] == 'attached':
            attached = record['events']['attached']
            new = attached['session_key']
            if request['action']=='assign_sessions' and attached.get('newSessionKey') != new:
                raise EvidenceConflict('Replacement UPF session differs from attached journal')
        else:
            continue
        if (old not in cohort or new in cohort or new == old or
                SessionKey(*json.loads(new)).supi != record['supi']):
            raise EvidenceConflict('Replacement session differs from attached journal')
        cohort.remove(old)
        cohort.add(new)
    if authority.iteration_context(*scope) != (opening, producer):
        raise EvidenceUnavailable('Scenario changed during UPF session readback')
    return cohort


def configure_placed_upfs(driver, config, provider, cohort_reader):
    if driver is None:
        return
    targets, existing = {}, {}
    bindings = config.get('session_inventory', {}).get('upf_bindings', {})
    for grant in config.get('targets', ()):
        params = grant.get('fixed_parameters') or {}
        if grant.get('action') == 'add_upf' and params.get('facility_id'):
            targets[grant['target_id']] = (params['facility_id'], params['template_id'], params['node_id'])
        if grant.get('action') == 'assign_sessions' and params == {'mode':'reestablish'}:
            name = grant['target_id']
            descriptor = bindings.get(name, {})
            pin = descriptor.get('existing_placement')
            if pin is not None:
                fields = {'facility_id','node_id','pod_name','pod_uid','native_upf_id','container'}
                if (not isinstance(pin,dict) or set(pin) != fields or not all(isinstance(v,str) and v for v in pin.values())
                        or not descriptor.get('native_node_ip')):
                    raise EvidenceIntegrityFault('Incomplete existing UPF placement pin')
                existing[name] = dict(pin, node_ip=descriptor['native_node_ip'])
    for name, pin in existing.items():
        if name in targets:
            raise EvidenceIntegrityFault('Conflicting existing and deployable UPF placement')
        targets[name] = (pin['facility_id'], None, pin['node_id'])
    driver.latency_placed_upfs = PlacedUpfs(targets, provider.api.inspect, cohort_reader, existing) if targets and provider else None
