"""State equivalence and typed native absence receipts for a commissioned census."""
from dataclasses import dataclass
import json


def _census_row_facts(row):
    """Keep raw heartbeat clocks in evidence, not in state-equivalence keys."""
    result={k:v for k,v in row.items() if k!='resource_version'}
    if 'boot_id' in row and isinstance(row.get('conditions'),list):
        result['conditions']=[{k:v for k,v in condition.items()
                               if k not in {'lastHeartbeatTime', 'reason', 'message'}}
                              for condition in row['conditions']]
    return result


def census_facts(receipt):
    """Compare observed facts, not read clocks or transport revisions.

    Callers must separately require a complete watch-linked continuity receipt.
    Object identity, readiness, resources, owners, image/config and node boot
    identity are retained. Transport resource versions and heartbeat timestamps
    are not resource-state changes; raw clocks remain in the receipt.
    """
    def rows(values):
        return [_census_row_facts(row) for row in values]
    result={k:v for k,v in receipt.items()
        if k not in {'openedAt','closedAt','observedAt','evidenceRef','sources','continuityFrom'}}
    for key in ('pods','nodes','configmaps'):
        if isinstance(result.get(key),list):result[key]=rows(result[key])
    for key in ('controllers','hostPods'):
        if isinstance(result.get(key),dict):
            result[key]={k:rows(v) if isinstance(v,list) else v for k,v in result[key].items()}
    return result


@dataclass(frozen=True)
class RuntimeAbsenceReceipt:
    """Bracketed observations in an explicitly enrolled local writer scope.

    CRI lists include stopped/unknown objects but expose no RPC-inflight counter
    or atomic membership revision. This is NOT a claim of such visibility.
    Pending controllers, native sends, orphan ownership and source drift block
    proof. The caller must keep the commissioned writer fence through its use.
    """
    commission_digest: str
    revision: str
    observed_at: float
    expires_at: float
    absent_targets: tuple[str, ...]
    absent_resident_pods: tuple[str, ...]
    runtime_pods: tuple[tuple[str, str, str], ...]
    native_json: str
    journal_revisions: tuple[tuple[str, str], ...]
    evidence_refs: tuple[str, ...]
    runtime_identity: tuple = ()
    runtime_sandboxes: tuple = ()
    runtime_containers: tuple = ()
    retired_resident_pods: tuple[str, ...] = ()

    def qualify_application_sandboxes(self, commission, classified, private_claims, *, settled_targets=None):
        """Qualify current and retired CRI attempts, never erase their presence.

        A NOTREADY sandbox is not a running workload or proof of absence. Its
        complete container list must independently show no live process; exact
        current Pod ownership or the persisted replacement predecessor is also
        required. Historical sandboxes remain in both physical capture cuts.
        """
        native = json.loads(self.native_json)
        pods = {p['uid']:p for p in native['pods']}
        stopped_residents = set()
        def known(uid, name):
            pod = pods.get(uid)
            if pod is None or pod['name'] != name:
                return False
            if uid in classified:
                return True
            labels = pod.get('role_labels', {})
            identifier = labels.get('cityverse.io/deployment-claim')
            claim = private_claims.get(identifier)
            if (claim is None or claim['owner_kind'] != 'allocation' or claim['status'] != 'committed'
                    or claim['target_key'] != '/'.join((commission.context, commission.namespace, 'Pod', name))
                    or claim['payload'].get('pod_uid') != uid):
                return False
            manifest = claim['payload']['request']['manifest']
            if claim['payload'].get('receiver_tmpdir_replacement', {}).get('new_uid') == uid:
                from backend.onprem.domain.intents.pod_spec import receiver_tmpdir_manifest
                manifest = receiver_tmpdir_manifest(manifest)
            expected = manifest['metadata']['labels']
            if (manifest['kind'] != 'Pod' or expected.get('cityverse.io/application-target') != name
                    or labels.get('cityverse.io/deployment-owner') != 'allocation'):
                return False
            from infrastructure.onprem.city_compiler.admission import spec_leaf_digests
            from backend.onprem.domain.intents.pod_spec import matches_pod_spec_leaves
            return matches_pod_spec_leaves(spec_leaf_digests(manifest['spec']), pod['spec_leaves'], admitted=True)

        if not self.runtime_sandboxes:
            if any(state != 'SANDBOX_READY' or not known(uid, name) for name,uid,state in self.runtime_pods):
                raise ValueError('bootstrap_runtime_container_proof_missing')
            return frozenset()
        if tuple(sorted((name,uid,state) for _,name,uid,state,_ in self.runtime_sandboxes)) != self.runtime_pods:
            raise ValueError('bootstrap_runtime_sandbox_membership_changed')
        sandbox_ids = {row[0] for row in self.runtime_sandboxes}
        if len(sandbox_ids) != len(self.runtime_sandboxes) or any(parent not in sandbox_ids
                for _,parent,_ in self.runtime_containers):
            raise ValueError('bootstrap_runtime_container_parent_unknown')
        ready = {}
        for sandbox,name,uid,state,attempt in self.runtime_sandboxes:
            if state == 'SANDBOX_READY':
                if pods.get(uid,{}).get('phase') == 'Failed':
                    raise ValueError('bootstrap_failed_resident_sandbox_not_stopped')
                if uid in ready or not known(uid, name):
                    raise ValueError('bootstrap_current_sandbox_identity_unclassified')
                ready[uid] = (sandbox,attempt)
        def terminated(pod):
            for declarations,statuses in ((pod['containers'],pod['container_statuses']),
                                         (pod['init_containers'],pod['init_container_statuses'])):
                if ({c['name'] for c in declarations} != {c['name'] for c in statuses}
                        or len(statuses) != len(declarations)
                        or any(set(c.get('state',{})) != {'terminated'}
                            or not c['state']['terminated'].get('finishedAt')
                            or type(c['state']['terminated'].get('exitCode')) is not int for c in statuses)):
                    return False
            return True
        for sandbox,name,uid,state,attempt in self.runtime_sandboxes:
            processes = [(identifier,status) for identifier,parent,status in self.runtime_containers if parent == sandbox]
            pod = pods.get(uid)
            if state == 'SANDBOX_READY':
                if pod.get('phase') == 'Running':
                    running = {identifier for identifier,status in processes if status == 'CONTAINER_RUNNING'}
                    current = {c['container_id'].removeprefix('containerd://') for c in pod['container_statuses']
                        if c.get('container_id') and set(c.get('state',{})) == {'running'}}
                    if not current or not current <= running:
                        raise ValueError('bootstrap_current_sandbox_process_identity_changed')
                continue
            if state != 'SANDBOX_NOTREADY' or any(status != 'CONTAINER_EXITED' for _,status in processes):
                raise ValueError('bootstrap_retired_sandbox_has_unstopped_container')
            # The application reader proves removal, releases, saved results
            # and named native absence for each target across its whole cut.
            # CRI may retain an exited Pod sandbox beyond that removal.
            removed = (settled_targets or {}).get(name)
            if removed is not None and pod is None and removed['podUid'] == uid:
                scenario, releases = removed['scenario'], removed['claims']
                if (scenario['instanceId'] == name and scenario['state'] == 'removed'
                        and not any(p['name'] == name for p in pods.values())
                        and len(releases) == 2 and releases[0] is not None
                        and releases[0]['payload']['pod_uid'] == uid
                        and all((kind == 'Service' and claim is None and removed.get('serviceNeverAdmitted') is True)
                            or claim is not None and claim['status'] == 'released' and claim['owner_kind'] == 'allocation'
                            and claim['owner_ref'] == scenario['request']['allocationId']
                            and claim['operation_id'] == scenario['request']['operationId']
                            and claim['target_key'] == '/'.join((commission.context,commission.namespace,kind,name))
                            for kind,claim in zip(('Pod','Service'),releases))):
                    continue
            if pod is not None and pod.get('name') == name and uid in classified:
                if pod.get('phase') == 'Running' and uid in ready and attempt < ready[uid][1]:
                    continue
                claim = private_claims.get(pod.get('role_labels',{}).get('cityverse.io/deployment-claim'))
                if (pod.get('phase') == 'Failed' and uid not in ready and terminated(pod)
                        and classified[uid].get('category') == 'ue' and claim is not None
                        and claim['payload'].get('pod_uid') == uid):
                    commission.inspect_execution_claim(claim)
                    stopped_residents.add(uid)
                    continue
            # A successfully deleted failed resident may leave an exited CRI
            # sandbox. Only the durable exact predecessor, not a name prefix or
            # a missing Kubernetes lookup, can explain that retained identity.
            predecessors = [c for c in private_claims.values()
                if bootstrap_resident_replacement(commission,c,include_committed=True,old_uid=uid) is not None
                and c['payload']['request']['manifest']['metadata']['name'] == name]
            for claim in private_claims.values():
                successor = claim['payload'].get('receiver_tmpdir_replacement') or {}
                new_uid = successor.get('new_uid')
                if (successor.get('old_uid') == uid and new_uid in ready and new_uid != uid
                        and claim['status'] == 'committed' and claim['owner_kind'] == 'allocation'
                        and claim['payload'].get('pod_uid') == new_uid
                        and claim['target_key'] == '/'.join((commission.context, commission.namespace, 'Pod', name))
                        and pods[new_uid]['role_labels'].get('cityverse.io/deployment-claim') == claim['id']
                        and known(new_uid, name)):
                    predecessors.append(claim)
            if len(predecessors) != 1 or uid in pods:
                raise ValueError('bootstrap_retired_sandbox_owner_unknown')
        return frozenset(stopped_residents)


def bootstrap_resident_replacement(commission, claim, *, include_committed=False, old_uid=None):
    """Authenticate one charged replacement for read-side classification only."""
    allowed_status = {'dispatch_unknown','committed'} if include_committed else {'dispatch_unknown'}
    if claim.get('status') not in allowed_status or type(claim.get('payload',{}).get('resident_replacement')) is not dict:
        return None
    commission.inspect_execution_claim(claim)
    current=claim['payload']['resident_replacement']
    body,request=current,claim['payload']['request']
    successor=None
    if old_uid is not None and body.get('old_uid') != old_uid:
        if not include_committed:
            return None
        history=claim['payload'].get('resident_replacement_history',[])
        matches=[i for i,value in enumerate(history) if value.get('old_uid')==old_uid]
        if not matches:
            return None
        if len(matches)!=1:
            raise ValueError('bootstrap_resident_replacement_history_ambiguous')
        index=matches[0]
        body=history[index]
        successor=(history[index+1] if index+1<len(history) else current)
    parent = body.get('previous_parent',{})
    manifest = request['manifest']
    owner_allowed = (claim['owner_ref'] == commission.digest or
                     (claim['payload'].get('registration_batch_id') and claim['owner_ref'] == commission.execution_digest))
    if (claim['owner_kind'] != 'bootstrap' or not owner_allowed or claim['site_id'] is not None
            or manifest.get('kind') != 'Pod' or body.get('phase') not in
                ({'delete-ready','delete-unknown','create-ready','create-unknown','committed'} if include_committed
                 else {'delete-ready','delete-unknown','create-ready','create-unknown'})
            or body.get('old_uid') != body.get('previous_readback',{}).get('pod_uid')
            or not body.get('old_uid') or not body.get('evidence_ref')
            or parent.get('operationId') != claim['operation_id']
            or type(parent.get('attempt')) is not int or parent['attempt'] < 1
            or type(body.get('attempt')) is not int or not 1 <= body['attempt'] <= commission.policy.max_attempts_per_target
            or body.get('max_attempts') != commission.policy.max_attempts_per_target
            or type(body.get('retry_exhausted')) is not bool
            or parent.get('nativeRequestSha256') != request['request_digest'].removeprefix('sha256:')
            or any(request.get(k) != claim.get(k) for k in ('cpu_millicores','memory_bytes','owner_ref',
                'owner_kind','operation_id','target_key','site_id','backing_id','backing_uid'))
            or ((body['phase'].startswith('create-') or body['phase']=='committed') and not body.get('absence_evidence_ref'))
            or (successor is not None and (body['phase']!='committed'
                or body.get('new_uid') != successor.get('old_uid') or not body.get('readback_evidence_ref')))
            or (successor is None and claim['status']=='committed' and (body['phase']!='committed'
                or body.get('new_uid') != claim['payload'].get('pod_uid') or not body.get('readback_evidence_ref')))):
        raise ValueError('bootstrap_resident_replacement_identity_changed')
    return body
