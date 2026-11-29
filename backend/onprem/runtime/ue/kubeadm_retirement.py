from __future__ import annotations
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from backend.onprem.core.time_codec import EVIDENCE_WINDOW, UE_UPF_WINDOW, age_fresh, is_fresh
from backend.onprem.core.native_dispatch import KubeadmMutationKind
import base64
import json
import re
import time


TERMINAL_SHUTDOWN = 'cityverse.io/terminal-shutdown'


class _KubeadmRetirementMixin:
    def retire_owned_pod(self, pod: dict, evidence: dict):
        """Ask real UEs to deregister, then wait for independently observed release.

        A bounded cohort per reconciliation limits subprocess work. A command ACK
        is never treated as proof that AMF/SMF/kernel state has been released.
        """
        from backend.onprem.core.time_codec import seconds
        metadata = pod['metadata']
        name, uid = metadata['name'], metadata.get('uid')
        fresh = self._read_kubectl('get', 'pod', name, '-o', 'json')
        current = fresh.get('metadata', {})
        if (not uid or current.get('uid') != uid
                or current.get('labels', {}).get('cityverse.io/managed-by') != 'onprem-ue-controller'
                or current.get('labels', {}).get('cityverse.io/generation') != metadata.get('labels', {}).get('cityverse.io/generation')):
            raise EvidenceConflict('Owned UE Pod identity changed before deregistration')
        supis = json.loads(current.get('annotations', {}).get('cityverse.io/supis', '[]'))
        if supis != json.loads(metadata.get('annotations', {}).get('cityverse.io/supis', '[]')):
            raise EvidenceConflict('Owned UE Pod SUPI allocation changed before deregistration')
        if not isinstance(supis, list) or not 1 <= len(supis) <= self.batch_size or len(set(supis)) != len(supis) or any(not isinstance(supi, str) or not re.fullmatch(r'imsi-[0-9]{15}', supi) for supi in supis):
            raise EvidenceIntegrityFault('Owned UE Pod SUPI list is invalid')
        if current.get('annotations', {}).get(TERMINAL_SHUTDOWN):
            if self.terminal_authorizer is None:
                raise EvidenceUnavailable('Terminal shutdown recovery authority unavailable')
            return self.retire_terminal_owned_pod(pod, evidence, lambda: self.terminal_authorizer(pod))
        terminated_device=self._quiescent_device_sidecar(fresh)
        if fresh.get('status', {}).get('phase') == 'Running' and not terminated_device:
            states = self.ue_states(name, supis)
            registered = [supi for supi, state in states.items() if state.get('mm-state') == 'MM-REGISTERED/NORMAL-SERVICE']
            quiescent = all(self.ue_quiescent(state) for state in states.values())
            if not registered and not quiescent:
                if self.terminal_authorizer is not None:
                    return self.retire_terminal_owned_pod(pod, evidence, lambda: self.terminal_authorizer(pod))
                raise EvidenceUnavailable('Waiting for UE registration state before normal deregistration')
            if not registered and uid not in self._deregistered_pod_uids:
                self._deregistered_pod_uids[uid] = time.time()
                return  # First actual quiescence observation; require later native release evidence.
        else:
            registered = []
        if registered:
            before_command = self._read_kubectl('get', 'pod', name, '-o', 'json').get('metadata', {})
            if (before_command.get('uid') != uid
                    or before_command.get('labels', {}).get('cityverse.io/generation') != metadata['labels'].get('cityverse.io/generation')
                    or before_command.get('annotations', {}).get('cityverse.io/supis') != current.get('annotations', {}).get('cityverse.io/supis')):
                raise EvidenceConflict('Owned UE Pod changed before normal deregistration command')
            for supi in registered:
                count, previous = self._deregister_attempts.get((uid, supi), (0, 0))
                if count >= 3 or (count and time.time() - previous < 30):
                    raise EvidenceUnavailable('Normal UE deregistration retry is bounded; wait or inspect protocol failure')
            owned_nas=callable(self.owned_native_nas)
            nas_command='deregister switch-off' if owned_nas else 'deregister disable-5g'
            nas_script=self._nas_script(registered,nas_command)
            prepared=self._prepare_mutation(KubeadmMutationKind.NAS_DEREGISTER,
                {'pod':fresh,'supis':registered}, ['kubectl','--context',self.context,'--namespace',self.namespace,
                    'exec',name,'-c','ue','--','sh','-c',nas_script])
            def dispatch():
                # Bookkeeping advances only after the final guard succeeds.
                def entered():
                    for supi in registered:
                        count, _ = self._deregister_attempts.get((uid, supi), (0, 0))
                        self._deregister_attempts[(uid, supi)] = (count + 1, time.time())
                return self._dispatch_prepared(prepared,on_enter=entered,
                    text=True,capture_output=True,timeout=12,check=False)
            dispatch.native_dispatch_request=prepared
            nas_target=None
            if owned_nas:nas_target,result=self.owned_native_nas(fresh,dispatch)
            else:result=dispatch()
            acknowledgements = {}
            if result.returncode == 0:
                for line in result.stdout.splitlines():
                    fields = line.split('\t')
                    if len(fields) != 2 or fields[0] in acknowledgements:
                        raise EvidenceIntegrityFault('Malformed UE deregistration acknowledgement')
                    acknowledgements[fields[0]] = base64.b64decode(fields[1], validate=True).decode().strip()
            if set(acknowledgements) != set(registered) or any(value != 'De-registration procedure triggered' for value in acknowledgements.values()):
                raise EvidenceUnavailable('UE deregistration acknowledgement incomplete')
            after = self._read_kubectl('get', 'pod', name, '-o', 'json')
            if after.get('metadata', {}).get('uid') != uid:
                raise EvidenceUnavailable('UE Pod changed during deregistration')
            if owned_nas:
                # The native adapter journals dispatch before IO. ACK remains
                # diagnostic: only later exact terminal/native census advances.
                # A lost ACK is never permission to send a second command.
                self.owned_native_nas_ack(nas_target)
            self._deregistered_pod_uids[uid] = time.time()
            return
        if terminated_device and callable(self.owned_native_teardown):
            # The adapter checks every pinned UE terminal/idle, restores exact
            # orphan core contexts, and never deletes Pods or replaces NAS.
            # The existing evidence below remains mandatory; a fresh next poll
            # must independently observe core disappearance before Pod deletion.
            self.owned_native_teardown()
        for row in evidence.get('ues', []):
            if str(row.get('supi', '')).startswith('residual-upf-'):
                raise EvidenceUnavailable('Waiting for unattributed native UPF residual release')
            if row.get('supi') in supis and (row.get('amf', {}).get('registered') is True
                    or row.get('smf', {}).get('sessionCount', 0) > 0
                    or row.get('upf', {}).get('pfcpSeid')):
                raise EvidenceUnavailable('Waiting for native AMF/SMF/UPF release after UE deregistration')
        acknowledged = self._deregistered_pod_uids.get(uid)
        if any(not evidence.get('sources', {}).get(source, {}).get('observedAt') for source in ('amf', 'smf', 'upf')):
            raise EvidenceUnavailable('Waiting for native post-deregistration source observations')
        if acknowledged is not None and any(seconds(evidence.get('sources', {}).get(source, {}).get('observedAt')) <= acknowledged for source in ('amf', 'smf', 'upf')):
            raise EvidenceUnavailable('Waiting for native post-deregistration source observations')
        now = time.time()
        if any(evidence.get('sources', {}).get(source, {}).get('available') is not True
               or not age_fresh(now - seconds(evidence.get('sources', {}).get(source, {}).get('observedAt')), UE_UPF_WINDOW if source == 'upf' else EVIDENCE_WINDOW)
               for source in ('amf', 'smf', 'upf')):
            raise EvidenceUnavailable('Waiting for fresh native AMF/SMF/UPF release evidence')
        # nr-cli ACK only means the command was queued. UERANSIM can cancel
        # deregistration while authenticating and later register again. MM-NULL
        # is the actual disabled NAS state; RM-REGISTERED may remain stale.
        if fresh.get('status', {}).get('phase') == 'Running' and not terminated_device:
            quiescent_at = self._quiescent_pod_uids.get(uid)
            if quiescent_at is None:
                states = self.ue_states(name, supis)
                if not all(self.ue_quiescent(state) for state in states.values()):
                    raise EvidenceUnavailable('Waiting for actual UE MM-NULL quiescence; command ACK is not shutdown proof')
                # Recollect AMF/SMF/UPF after this observation.  Reusing the
                # pre-quiescence snapshot can expire during a slow kubectl exec
                # and cannot prove that release followed MM-NULL.
                self._quiescent_pod_uids[uid] = time.time()
                return
            if any(seconds(evidence['sources'][source]['observedAt']) <= quiescent_at
                   for source in ('amf', 'smf', 'upf')):
                raise EvidenceUnavailable('Waiting for post-quiescence native release evidence')
            # Quiescence is not sticky: UERANSIM may re-register after the
            # earlier MM-NULL observation.  Never delete from cached proof.
            states = self.ue_states(name, supis)
            if not all(self.ue_quiescent(state) for state in states.values()):
                self._quiescent_pod_uids.pop(uid, None)
                raise EvidenceUnavailable('UE re-registered after quiescence; normal deregistration retry required')
            current = self._read_kubectl('get', 'pod', name, '-o', 'json').get('metadata', {})
            if current.get('uid') != uid or current.get('annotations', {}).get('cityverse.io/supis') != fresh['metadata'].get('annotations', {}).get('cityverse.io/supis'):
                raise EvidenceUnavailable('UE Pod changed during quiescence observation')
        if terminated_device:
            actual=self._read_kubectl('get','pod',name,'-o','json')
            if actual.get('metadata',{}).get('uid')!=uid or not self._quiescent_device_sidecar(actual):
                raise EvidenceConflict('Owned terminated device or idle manager changed before retirement')
        self.delete_owned_pod(fresh)
        self._quiescent_pod_uids.pop(uid, None)

    def _retire_cohort(self, pods: list, evidence: dict, *, maximum_generation: int, watchdog_ack_only=False):
        """Advance up to four independent Pods, retaining ordinary delete grace.

        Called under UEController's generation lock, sequentially (no shared
        SQLite/thread mutations). Validate the entire cohort before any work.
        A terminating Pod still blocks reallocation, but cannot monopolize the
        next Pod's NAS release while kubelet completes its standard grace.
        """
        from backend.onprem.core.time_codec import seconds
        seen_uids, seen_names, seen_supis = set(), set(), set()
        for pod in pods:
            meta = pod.get('metadata', {})
            labels = meta.get('labels', {})
            label = labels.get('cityverse.io/generation', '')
            uid, name = meta.get('uid'), meta.get('name')
            if (labels.get('cityverse.io/managed-by') != 'onprem-ue-controller'
                    or not isinstance(label, str) or not re.fullmatch(r'[1-9][0-9]*', label)
                    or int(label) > maximum_generation or not isinstance(uid, str) or not uid
                    or not isinstance(name, str) or not re.fullmatch(r'cv-ue-g' + label + r'-[0-9]+', name)
                    or uid in seen_uids or name in seen_names):
                raise EvidenceIntegrityFault('Retirement cohort ownership or generation is inconsistent')
            try:
                supis = json.loads(meta.get('annotations', {}).get('cityverse.io/supis', '[]'))
            except (TypeError, ValueError):
                raise EvidenceIntegrityFault('Retirement cohort SUPI allocation is malformed') from None
            if (not isinstance(supis, list) or not 1 <= len(supis) <= self.batch_size
                    or any(not isinstance(s, str) or not re.fullmatch(r'imsi-[0-9]{15}', s) for s in supis)
                    or len(set(supis)) != len(supis) or seen_supis.intersection(supis)):
                raise EvidenceIntegrityFault('Retirement cohort SUPI allocations overlap or are malformed')
            seen_uids.add(uid)
            seen_names.add(name)
            seen_supis.update(supis)
        pending = sorted((p for p in pods if not p['metadata'].get('deletionTimestamp')),
                         key=lambda p: p['metadata']['name'])
        if not pending:
            return  # No completion claim: caller still observes old Pod presence.
        offset = self._retirement_cursor % len(pending)
        selected = (pending[offset:] + pending[:offset])[:4]
        self._retirement_cursor = (offset + len(selected)) % len(pending)
        failures = []
        for pod in selected:
            now = time.time()
            try:
                try:
                    fresh_sources = all(evidence.get('sources', {}).get(source, {}).get('available') is True
                        and age_fresh(now - seconds(evidence['sources'][source].get('observedAt')), UE_UPF_WINDOW if source in {'ue', 'upf'} else EVIDENCE_WINDOW)
                        for source in ('ue', 'amf', 'smf', 'upf'))
                except (TypeError, ValueError):
                    fresh_sources = False
                if not fresh_sources:
                    if not watchdog_ack_only:
                        raise EvidenceUnavailable('Retirement cohort source evidence expired')
                    # Preserve the explicit watchdog's owned NAS shutdown path.
                    # Strip source proof: it may ACK, but cannot pass any DELETE
                    # branch without fresh post-ACK AMF/SMF/UPF observations.
                    self.retire_owned_pod(pod, {'ues': evidence.get('ues', [])})
                else:
                    self.retire_owned_pod(pod, evidence)
            except Exception as exc:
                failures.append(exc)
        if failures:
            # Other independent Pods were still advanced; never hide a failed
            # member or report this cohort as released based on partial success.
            raise failures[0]

    def delete_unstarted_owned_pod(self, pod: dict):
        """Private cancel caller must also prove CRI/native absence under writer lock."""
        from backend.onprem.domain.evidence.ue import never_started_pod as pending
        uid, version = pending(pod)
        metadata = pod['metadata']
        name = metadata.get('name', '')
        if (metadata.get('namespace') != self.namespace
                or metadata.get('labels', {}).get('cityverse.io/managed-by') != 'onprem-ue-controller'
                or not re.fullmatch(r'cv-ue-g[1-9][0-9]*-[0-9]+', name)):
            raise EvidenceConflict('Exact managed unstarted cancellation target required')
        self._write_kubectl(KubeadmMutationKind.POD_DELETE, {'pod': pod}, 'delete', '--raw',
            f'/api/v1/namespaces/{self.namespace}/pods/{name}', '-f', '-',
            body={'apiVersion': 'v1', 'kind': 'DeleteOptions',
                'preconditions': {'uid': uid, 'resourceVersion': version}, 'propagationPolicy': 'Background'})

    def delete_owned_pod(self, pod: dict):
        metadata = pod.get('metadata', {})
        name, uid = metadata.get('name', ''), metadata.get('uid')
        if (not uid or not re.fullmatch(r'cv-ue-g[0-9]+-[0-9]+', name)
                or metadata.get('labels', {}).get('cityverse.io/managed-by') != 'onprem-ue-controller'):
            raise EvidenceConflict('Cannot delete a Pod without exact managed identity')
        # Normal kubectl delete does not accept -o json or enforce UID
        # preconditions. Raw DELETE retains kubeconfig transport and atomically
        # rejects a replacement Pod with the same name. Default grace is kept.
        self._write_kubectl(KubeadmMutationKind.POD_DELETE, {'pod':pod}, 'delete', '--raw', f'/api/v1/namespaces/{self.namespace}/pods/{name}', '-f', '-',
                     body={'apiVersion': 'v1', 'kind': 'DeleteOptions',
                           'preconditions': {'uid': uid}, 'propagationPolicy': 'Background'})

    @staticmethod
    def _terminal_native_absent(evidence, supis, *, after=0):
        from backend.onprem.core.time_codec import seconds
        now = time.time()
        for source in ('amf', 'smf', 'upf'):
            value = evidence.get('sources', {}).get(source, {})
            at = seconds(value.get('observedAt'))
            if value.get('available') is not True or not after < at <= now + 1 or not is_fresh(at, now, EVIDENCE_WINDOW):
                raise EvidenceUnavailable('Terminal shutdown requires fresh post-event native absence')
        if not isinstance(evidence.get('ues'), list):
            raise EvidenceUnavailable('Terminal shutdown native inventory missing')
        for row in evidence['ues']:
            if str(row.get('supi', '')).startswith('residual-upf-') or (row.get('supi') in supis and
                    (row.get('amf', {}).get('registered') is True or row.get('smf', {}).get('sessionCount', 0) > 0
                     or row.get('upf', {}).get('pfcpSeid'))):
                raise EvidenceConflict('Terminal shutdown native resource remains')

    def _terminal_denied_states(self, name, supis):
        # Eligibility for guarded PROCESS termination, not NAS quiescence.
        # LIMITED-SERVICE/5U1 is a separate failed-round case, never a 5U3
        # rejection or a successful deregistration ACK. All sibling/native,
        # authority, process and post-termination guards remain mandatory.
        states = self.ue_states(name, supis)
        if set(states) != set(supis):
            raise EvidenceUnavailable('Terminal shutdown exact NAS population missing')
        denied = []
        for supi, state in states.items():
            if state.get('has-emergency') is not False:
                raise EvidenceConflict('Terminal shutdown emergency state not safely absent')
            if self.ue_quiescent(state):
                continue
            rejected = (state.get('5u-state') == '5U3-ROAMING-NOT-ALLOWED'
                        and state.get('mm-state') == 'MM-DEREGISTERED/NO-CELL-AVAILABLE')
            limited = (state.get('5u-state') == '5U1-UPDATED'
                       and state.get('mm-state') == 'MM-DEREGISTERED/LIMITED-SERVICE'
                       and state.get('sim-inserted') is True)
            attempting = (state.get('5u-state') == '5U2-NOT-UPDATED'
                          and state.get('mm-state') == 'MM-DEREGISTERED/ATTEMPTING-REGISTRATION'
                          and state.get('sim-inserted') is True)
            if (state.get('rm-state') != 'RM-DEREGISTERED' or state.get('cm-state') != 'CM-IDLE'
                    or not (rejected or limited or attempting)):
                raise EvidenceUnavailable('Terminal shutdown requires normal sibling deregistration first')
            denied.append(supi)
        if not denied:
            raise EvidenceUnavailable('Terminal shutdown denied UE proof missing')
        return states, denied

    def retire_terminal_owned_pod(self, pod, evidence, authorization):
        """Retirement recovery requires explicit trusted failed-round authority.

        authorization is a trusted live durable-ledger reader, not HTTP data.
        Signal reservation persists on the exact Pod BEFORE exec. An interrupted
        reservation is unknown and cannot be replayed, even after backend restart.
        """
        from backend.onprem.core.time_codec import seconds
        expected = pod.get('metadata', {})
        name, uid = expected.get('name'), expected.get('uid')
        allocation = expected.get('annotations', {}).get('cityverse.io/supis')
        generation = expected.get('labels', {}).get('cityverse.io/generation')
        try:
            supis = json.loads(allocation)
        except (TypeError, ValueError):
            raise EvidenceIntegrityFault('Terminal shutdown allocation invalid') from None
        if (not isinstance(supis, list) or not 1 <= len(supis) <= self.batch_size
                or len(set(supis)) != len(supis) or any(not isinstance(s, str) or not re.fullmatch(r'imsi-[0-9]{15}', s) for s in supis)
                or not isinstance(generation, str) or not re.fullmatch(r'[1-9][0-9]*', generation)
                or not isinstance(name, str) or not re.fullmatch(r'cv-ue-g' + generation + r'-[0-9]+', name)
                or not isinstance(uid, str) or not uid
                or not callable(authorization)):
            raise EvidenceConflict('Terminal shutdown ownership invalid')

        authority_identity = None
        def fence():
            nonlocal authority_identity
            auth = authorization()
            if (not isinstance(auth, dict) or auth.get('executionOutcome') not in {'failed', 'cancelled'}
                    or auth.get('stage') != 'cleaning' or not isinstance(auth.get('roundId'), str) or not auth['roundId']
                    or auth.get('generation') != int(generation) or auth.get('podUid') != uid
                    or auth.get('supis') != supis):
                raise EvidenceConflict('Terminal shutdown failed-round authority changed')
            identity = {k: auth[k] for k in ('roundId', 'generation', 'podUid', 'supis')}
            if authority_identity is not None and identity != authority_identity:
                raise EvidenceConflict('Terminal shutdown durable round identity changed')
            authority_identity = identity
            fresh = self._read_kubectl('get', 'pod', name, '-o', 'json')
            meta = fresh.get('metadata', {})
            specs = [c for c in fresh.get('spec', {}).get('containers', []) if c.get('name') == 'ue']
            statuses = [c for c in fresh.get('status', {}).get('containerStatuses', []) if c.get('name') == 'ue']
            if (meta.get('uid') != uid or meta.get('deletionTimestamp')
                    or meta.get('labels', {}).get('cityverse.io/managed-by') != 'onprem-ue-controller'
                    or meta.get('labels', {}).get('cityverse.io/generation') != generation
                    or meta.get('annotations', {}).get('cityverse.io/supis') != allocation
                    or fresh.get('spec', {}).get('restartPolicy') != 'Never'
                    or fresh.get('spec', {}).get('hostPID') is True or fresh.get('spec', {}).get('shareProcessNamespace') is True
                    or len(specs) != 1 or specs[0].get('image') != self.image
                    or specs[0].get('command') != ['/ueransim/nr-ue', '-c', '/run/ue/config.yaml', '-t', str(self.tempo_ms), '-n', str(len(supis))]
                    or len(statuses) != 1 or type(statuses[0].get('restartCount')) is not int or statuses[0]['restartCount'] != 0
                    or not re.fullmatch(r'containerd://[0-9a-f]{64}', statuses[0].get('containerID', ''))):
                raise EvidenceConflict('Terminal shutdown Pod/container fence changed')
            return fresh, statuses[0], auth

        fresh, container, auth = fence()
        stored = fresh['metadata'].get('annotations', {}).get(TERMINAL_SHUTDOWN)
        if stored:
            try:
                intent = json.loads(stored)
            except (ValueError, TypeError):
                raise EvidenceIntegrityFault('Terminal shutdown durable intent malformed') from None
            if (intent.get('podUid') != uid or intent.get('supis') != supis or intent.get('generation') != int(generation)
                    or intent.get('roundId') != auth['roundId'] or intent.get('containerID') != container['containerID']):
                raise EvidenceConflict('Terminal shutdown intent ownership changed')
            terminated = container.get('state', {}).get('terminated', {})
            stop_bound = intent['reservedAt']
            if (terminated.get('containerID') != intent['containerID'] or type(terminated.get('exitCode')) is not int or terminated['exitCode'] != 0
                    or not terminated.get('finishedAt') or seconds(terminated['finishedAt']) < int(stop_bound)):
                raise EvidenceUnavailable('Terminal shutdown outcome unknown; no signal replay')
            if 'terminatedObservedAt' not in intent:
                # Kubelet finishedAt may have only second precision. Persist the
                # actual time this exact terminated container was read, then wait
                # for independently collected native observations AFTER it.
                updated = {**intent, 'terminatedObservedAt': time.time(), 'terminatedState': terminated}
                self._write_kubectl(KubeadmMutationKind.TERMINAL_PATCH, {'pod':fresh,'intent':updated}, 'patch', 'pod', name, '--type=json', '-o', 'json', '-p', json.dumps([
                    {'op': 'test', 'path': '/metadata/uid', 'value': uid},
                    {'op': 'test', 'path': '/metadata/resourceVersion', 'value': fresh['metadata']['resourceVersion']},
                    {'op': 'test', 'path': '/metadata/annotations/cityverse.io~1terminal-shutdown', 'value': stored},
                    {'op': 'replace', 'path': '/metadata/annotations/cityverse.io~1terminal-shutdown', 'value': json.dumps(updated, sort_keys=True)}]))
                return 'termination_observed_waiting_native'
            if intent.get('terminatedState') != terminated:
                raise EvidenceConflict('Terminal shutdown terminated state changed')
            self._terminal_native_absent(evidence, supis, after=intent['terminatedObservedAt'])
            final, final_container, _ = fence()
            if final_container != container:
                raise EvidenceUnavailable('Terminal shutdown termination observation changed')
            self._terminal_native_absent(evidence, supis, after=intent['terminatedObservedAt'])
            self.delete_owned_pod(final)
            return 'delete_requested'
        if not container.get('state', {}).get('running'):
            raise EvidenceUnavailable('Terminal shutdown requires exact running process')
        states, denied = self._terminal_denied_states(name, supis)
        self._terminal_native_absent(evidence, supis)
        process = self.terminal_process(name)
        fresh, checked, _ = fence()
        if checked != container:
            raise EvidenceUnavailable('Terminal shutdown container changed during process read')
        self._terminal_native_absent(evidence, supis)
        intent = {'version': 1, 'roundId': auth['roundId'], 'generation': int(generation), 'podUid': uid,
                  'supis': supis, 'deniedSupis': [s for s in denied if states[s].get('5u-state') == '5U3-ROAMING-NOT-ALLOWED'],
                  **({'limitedServiceSupis': [s for s in denied if states[s].get('5u-state') == '5U1-UPDATED']}
                     if any(states[s].get('5u-state') == '5U1-UPDATED' for s in denied) else {}),
                  'containerID': container['containerID'],
                  'process': process, 'reservedAt': time.time()}
        self._write_kubectl(KubeadmMutationKind.TERMINAL_PATCH, {'pod':fresh,'intent':intent}, 'patch', 'pod', name, '--type=json', '-o', 'json', '-p', json.dumps([
            {'op': 'test', 'path': '/metadata/uid', 'value': uid},
            {'op': 'test', 'path': '/metadata/resourceVersion', 'value': fresh['metadata']['resourceVersion']},
            {'op': 'add', 'path': '/metadata/annotations/cityverse.io~1terminal-shutdown', 'value': json.dumps(intent, sort_keys=True)}]))
        final, checked, _ = fence()
        if checked != container or json.loads(final['metadata']['annotations'].get(TERMINAL_SHUTDOWN, '{}')) != intent:
            raise EvidenceConflict('Terminal shutdown reservation changed')
        if self.ue_states(name, supis) != states:
            raise EvidenceConflict('Terminal shutdown NAS state changed after reservation')
        final, checked, _ = fence()
        try:
            final_raw = final['metadata']['annotations'].get(TERMINAL_SHUTDOWN, '{}')
            final_intent = json.loads(final_raw)
        except (KeyError, TypeError, ValueError):
            raise EvidenceIntegrityFault('Terminal shutdown reservation malformed before signal') from None
        if (checked != container or final_intent != intent
                or final_raw != json.dumps(intent, sort_keys=True)):
            raise EvidenceConflict('Terminal shutdown container or reservation changed before signal')
        self._terminal_native_absent(evidence, supis)
        # PID 1 cannot be reused within this same living container. Recheck every
        # process field in the very exec that sends TERM; never KILL or killall.
        return self._terminal_signal(name, process, target={'pod':final,'intent':intent})
