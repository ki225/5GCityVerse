"""Commissioned ReattachPorts over the existing resident FreeRAN driver.

No new Kubernetes client: every read goes through the driver's read_pods/read_pod
(kubectl or the metadata Pod reader) and the RegistrationEvidenceReader; every
write is a typed KubeadmMutation prepared by the driver and dispatched through
driver._dispatch_prepared, so the commissioned final mutation guard (fence) sees
it and the mutation's request id/body digest form the receipt.

- deregister: graceful POD_DELETE of the resident UE Pod; free-ran-ue's SIGTERM
  handler sends NAS deregistration before exit.
- register: POD_CREATE of the same resident manifest (driver.pod_manifest) with
  spatialAccess.endpoint = target gNB workload, so the UE config's GNB_HOST
  resolves to the target gNB. Generation is bumped to avoid a name clash.
- activate_session: RegistrationTransport.activate (kubectl exec ue-control).
"""
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from copy import deepcopy
import json
import re
import time

from backend.onprem.core.native_dispatch import KubeadmMutationKind

from backend.onprem.runtime.ue.reattach_operation import GnbAccess, UeAttachment

_POD = re.compile(r'cv-ue-g([1-9][0-9]*)-([0-9]+)')


def _receipt(mutation, result):
    return dict(kind=mutation.kind.value, requestId=mutation.request_id, bodySha256=mutation.body_sha256,
                returncode=result.returncode)


class KubeadmReattachPorts:
    # The traffic-manager sidecar and its native job disappear together with the UE Pod.
    replaces_workload_pod = True

    def __init__(self, driver, evidence_reader, commission, *, source_gnb_ids=None, monotonic=time.monotonic):
        """source_gnb_ids maps RAN source logical ids to city gNB ids (identity when omitted)."""
        from backend.onprem.domain.city.startup import deployed_gnb_cells
        if getattr(driver, '_final_mutation_guard', None) is None:
            raise EvidenceIntegrityFault('Commissioned final mutation guard required for reattach')
        self.driver, self.reader, self.commission = driver, evidence_reader, commission
        self.cells = {cell['id']: cell for cell in deployed_gnb_cells(commission.compiled)}
        self.source_gnb_ids = dict(source_gnb_ids or {})
        self.monotonic = monotonic
        self._templates = {}

    def _remaining(self, deadline):
        remaining = deadline - self.monotonic()
        if remaining <= 0:
            raise EvidenceUnavailable('Reattach native deadline expired')
        return remaining

    def gnb(self, gnb_id):
        cell = self.cells.get(gnb_id)
        topology = getattr(self.driver, 'gnb_topology', None)
        if cell is None and (topology is None or gnb_id not in topology.candidates):
            return None
        listing = self.driver.read_pods()
        if cell is None:
            row = topology.observed(listing).get(gnb_id)
            if row is None:
                return None
            cell, pod = row
            uid = pod['metadata']['uid']
            return GnbAccess(gnb_id, cell['workload'], True, uid, 'pod:' + uid)
        pods = [p for p in listing.get('items', ())
                if p.get('metadata', {}).get('labels', {}).get('app.kubernetes.io/name') == cell['workload']
                and p['metadata'].get('deletionTimestamp') is None]
        from backend.onprem.runtime.ue.gnb_deployment import ready as pod_ready
        ready = (len(pods) == 1 and pod_ready(pods[0]) and any(
            c.get('name') == cell['workload'] and c.get('ready') is True
            for c in pods[0]['status'].get('containerStatuses', ())))
        uid = pods[0]['metadata'].get('uid') if len(pods) == 1 else None
        return GnbAccess(gnb_id, cell['workload'], ready, uid, 'pod:' + uid if uid else 'gnb-pod-unavailable')

    def _resident_pod(self, supi):
        pods = [p for p in self.driver.read_pods().get('items', ())
                if p.get('metadata', {}).get('annotations', {}).get('cityverse.io/ue-lifecycle-owner') == 'resident-population'
                and json.loads(p['metadata']['annotations'].get('cityverse.io/supis', '[]')) == [supi]
                and p['metadata'].get('deletionTimestamp') is None]
        if len(pods) > 1:
            raise EvidenceIntegrityFault('Several resident Pods hold one SUPI')
        return pods[0] if pods else None

    def attachment(self, supi, *, deadline):
        pod = self._resident_pod(supi)
        if pod is None:
            return UeAttachment(supi, None, None, 'absent')
        name = pod['metadata']['name']
        self._templates[supi] = deepcopy(pod)
        try:
            evidence = self.reader.observe(name, supi, deadline=deadline)
        except EvidenceUnavailable:
            return UeAttachment(supi, None, name, 'unknown', 'unknown', pod_uid=pod['metadata'].get('uid'))
        native = evidence.native_snapshot
        return UeAttachment(supi, self.source_gnb_ids.get(evidence.serving_gnb_id, evidence.serving_gnb_id), name,
                            native['registrationState'], native['sessionState'], native.get('ueIp') or None,
                            evidence.evidence_ref, pod['metadata'].get('uid'),
                            (native['dnn'], native['sst'], native['sd']) if native['sessionState'] == 'active' else None)

    def deregister(self, attachment, *, operation_id, deadline):
        timeout = self._remaining(deadline)
        name = attachment.pod_name
        old = self._templates.get(attachment.supi, {}).get('metadata', {})
        if (not _POD.fullmatch(name or '') or old.get('name') != name
                or old.get('uid') != attachment.pod_uid or not attachment.pod_uid
                or not old.get('resourceVersion')):
            raise EvidenceConflict('Exact resident Pod version required for reattach')
        target = dict(supi=attachment.supi, podName=name, podUid=attachment.pod_uid,
                      resourceVersion=old['resourceVersion'], operationId=operation_id, purpose='ue-reattach-deregister')
        body = json.dumps(dict(apiVersion='v1', kind='DeleteOptions', propagationPolicy='Background',
                              preconditions=dict(uid=attachment.pod_uid, resourceVersion=old['resourceVersion'])),
                          sort_keys=True, separators=(',', ':'))
        argv = ['kubectl', '--context', self.driver.context, '--namespace', self.driver.namespace, 'delete',
                '--raw', f'/api/v1/namespaces/{self.driver.namespace}/pods/{name}', '-f', '-']
        mutation = self.driver._prepare_mutation(KubeadmMutationKind.POD_DELETE, target, argv, input_text=body)
        result = self.driver._dispatch_prepared(mutation, input=body, text=True, capture_output=True,
                                                timeout=timeout, check=False)
        self.driver._kubectl_result(result)
        while True:
            remaining = self._remaining(deadline)
            pods = self.driver.read_pods()['items']
            matches = [p['metadata'] for p in pods if p['metadata']['name'] == name]
            if not matches:
                break
            if any(p.get('uid') != attachment.pod_uid for p in matches):
                raise EvidenceUnavailable('Resident Pod replaced during deregistration')
            time.sleep(min(0.2, remaining))
        return _receipt(mutation, result)

    def register(self, supi, gnb, *, operation_id, deadline):
        timeout = self._remaining(deadline)
        old = self._templates.get(supi)
        binding = next(b for b in self.commission.bindings if b.supi == supi)
        generation, index = 1, self.commission.bindings.index(binding)
        if old is not None:
            match = _POD.fullmatch(old['metadata']['name'])
            generation, index = int(match.group(1)) + 1, int(match.group(2))
        shard = dict(slice=binding.native_access_slice, credentialGroup=binding.credential_group, supis=[supi],
                     lifecycleOwner='resident-population', spatialAccess={'endpoint': gnb.endpoint})
        manifest = self.driver.pod_manifest(generation, index, shard)
        if old is not None:  # keep the commissioned single-host placement of the replaced Pod
            for key in ('nodeName', 'nodeSelector'):
                manifest['spec'].pop(key, None)
                if key in old['spec']:
                    manifest['spec'][key] = deepcopy(old['spec'][key])
            for key, value in old['metadata'].get('labels', {}).items():
                manifest['metadata']['labels'].setdefault(key, value)
        manifest['metadata']['annotations']['cityverse.io/reattach-operation'] = operation_id
        body = json.dumps(manifest, sort_keys=True, separators=(',', ':'), allow_nan=False)
        mutation = self.driver._prepare_mutation(KubeadmMutationKind.POD_CREATE,
            dict(supi=supi, gnbId=gnb.gnb_id, operationId=operation_id, manifest=manifest,
                 purpose='ue-reattach-register'),
            ['kubectl', '--context', self.driver.context, '--namespace', self.driver.namespace,
             'create', '-f', '-', '-o', 'json'], input_text=body)
        result = self.driver._dispatch_prepared(mutation, input=body, text=True, capture_output=True,
                                                timeout=timeout, check=False)
        self.driver._kubectl_result(result)
        return dict(_receipt(mutation, result), podName=manifest['metadata']['name'])

    def activate_session(self, supi, *, operation_id, deadline, service=None):
        self._remaining(deadline)
        pod = self._resident_pod(supi)
        if pod is None:
            raise EvidenceUnavailable('Resident UE Pod absent; cannot establish PDU session')
        control = self.driver.registration_control
        snapshot, _ = control.status(pod['metadata']['name'], supi)
        services = control.profile.services(supi)
        matches = [s for s in services if service is None or (s.dnn, s.sst, s.sd) == service]
        if len(matches) != 1:
            raise EvidenceIntegrityFault('Cannot identify the commissioned PDU service for reattachment')
        service = matches[0]
        after = control.activate(pod['metadata']['name'], supi, incarnation=snapshot['incarnation'],
                                 operation_id=operation_id, expected_revision=snapshot['revision'], service=service)
        return dict(kind=KubeadmMutationKind.UE_SESSION_ACTIVATE.value, operationId=operation_id,
                    sessionState=after['sessionState'], revision=after['revision'])
