"""Read-only native census for commissioned city baseline adoption.

Policy candidates are observations, never operator authorization.  The operator
must pin and sign off the exact identities before an allocation can use them.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
import math
from backend.onprem.domain.city.startup import deployed_gnb_cells
from backend.onprem.domain.intents.infrastructure import digest
from backend.onprem.domain.evidence.native_census import RuntimeAbsenceReceipt, bootstrap_resident_replacement
from backend.onprem.core.errors import LocalRuntimeCaptureChanged
from backend.onprem.runtime.resources.native_city_census import (
    NativeCensusFenceUnavailable,
    _only_watch_fence_unavailable,
)
from backend.onprem.runtime.resources.native_city_inventory import NativeCityInventory


def _unsent_bootstrap_infrastructure_claim(commission, claim):
    """True only for this execution's never-dispatched core/RAN CREATE hold."""
    payload = claim.get('payload')
    execution = getattr(commission, 'execution_digest', None)
    if (claim.get('status') != 'held' or claim.get('owner_kind') != 'bootstrap'
            or type(execution) is not str or claim.get('owner_ref') != execution
            or type(payload) is not dict or payload.get('registration_batch_id') is not None
            or 'resident_replacement' in payload
            or type(claim.get('operation_id')) is not str):
        return False
    kind, separator, target = claim['operation_id'].removeprefix(execution + ':').partition(':')
    if (not claim['operation_id'].startswith(execution + ':') or not separator
            or kind not in {'core', 'ran'} or not target):
        return False
    manifest = payload.get('request', {}).get('manifest', {})
    if type(manifest.get('metadata', {}).get('name')) is not str or not manifest['metadata']['name']:
        return False
    commission.inspect_execution_claim(claim)
    return True


class LocalRuntimeAbsenceSource:
    """Read the commissioned Ubuntu runtime, never a temporary/debug Pod.

    First enrollment requires coordinated old-writer quiescence. The configured
    policy binds that operational scope to the actual host gate and node;
    it cannot make arbitrary external crictl/containerd clients cooperative.
    """
    def __init__(self, path, *, host_gate):
        from backend.onprem.storage.core.host_admission import HostAdmissionGate
        if type(host_gate) is not HostAdmissionGate:
            raise ValueError('local_runtime_host_gate_required')
        self.path, self.host_gate = str(path), host_gate
        self._policy()

    def _policy(self):
        from backend.onprem.storage.core.private_files import private_document
        value, _ = private_document(self.path)
        fields = {'schemaVersion', 'commissionDigest', 'context', 'namespace', 'clusterUid', 'namespaceUid',
            'nodeName', 'nodeUid', 'hostBootId', 'runtimeEndpoint', 'crictlPath',
            'runtimeName', 'runtimeVersion', 'runtimeApiVersion',
            'hostAdmissionPolicyPath', 'writerScope', 'migrationEvidenceRef',
            'kubeletPid', 'kubeletStartTicks'}
        numeric = {'kubeletPid', 'kubeletStartTicks'}
        if (type(value) is not dict or set(value) not in (fields, fields | {'kubeletConfig'})
                or value['schemaVersion'] != 'cityverse.local-runtime-absence/v2'
                or value['writerScope'] != 'enrolled-kubernetes-only'
                or any(type(value[k]) is not str or not value[k] for k in fields - numeric)
                or any(type(value[k]) is not int or value[k] <= 0 for k in ('kubeletPid', 'kubeletStartTicks'))
                or value['hostAdmissionPolicyPath'] != self.host_gate.path):
            raise ValueError('local_runtime_policy_unavailable')
        if 'kubeletConfig' in value:
            config = value['kubeletConfig']
            if (type(config) is not dict or set(config) != {'path'}
                    or type(config['path']) is not str or not config['path']):
                raise ValueError('local_runtime_kubelet_config_path_invalid')
        gate = self.host_gate._policy()
        if any(value[k] != gate[k] for k in ('commissionDigest', 'context', 'namespace')):
            raise ValueError('local_runtime_gate_scope_mismatch')
        return value

    @staticmethod
    def _kubelet_endpoint(policy, args):
        """Bind kubeadm's file configuration without guessing a default endpoint."""
        import hashlib
        import os
        import stat
        import yaml
        from pathlib import Path

        def flag(name):
            values = [arg.split('=', 1)[1] for arg in args if arg.startswith(name + '=')]
            values.extend(args[i+1] for i, arg in enumerate(args[:-1]) if arg == name)
            if len(values) > 1 or name in args[-1:]:
                raise ValueError('local_runtime_kubelet_scope_ambiguous')
            return values[0] if values else None

        if flag('--config-dir') is not None:
            raise ValueError('local_runtime_kubelet_config_dropins_uncommissioned')
        endpoint, configured = flag('--container-runtime-endpoint'), flag('--config')
        pin = policy.get('kubeletConfig')
        if configured is None:
            if pin is not None:
                raise ValueError('local_runtime_kubelet_config_unbound')
            return endpoint, None
        if type(pin) is not dict or set(pin) != {'path'} or configured != pin.get('path'):
            raise ValueError('local_runtime_kubelet_config_unbound')
        path = Path(configured)
        if not path.is_absolute() or path.is_symlink() or path.resolve() != path:
            raise ValueError('local_runtime_kubelet_config_path_invalid')
        before = path.stat()
        if (not stat.S_ISREG(before.st_mode) or before.st_size > 1024*1024
                or os.name == 'posix' and (before.st_mode & 0o022 or before.st_uid not in (0, os.geteuid()))):
            raise ValueError('local_runtime_kubelet_config_identity_invalid')
        with path.open('rb') as stream:
            opened = os.fstat(stream.fileno())
            raw = stream.read(1024*1024 + 1)
        after = path.stat()
        identity = lambda s: (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns, s.st_uid, s.st_mode)
        if identity(before) != identity(opened) or identity(before) != identity(after):
            raise ValueError('local_runtime_kubelet_config_changed')

        class UniqueLoader(yaml.SafeLoader):
            pass

        def mapping(loader, node, deep=False):
            result = {}
            for key_node, value_node in node.value:
                key = loader.construct_object(key_node, deep=deep)
                if type(key) is not str or key in result:
                    raise ValueError('local_runtime_kubelet_config_duplicate_field')
                result[key] = loader.construct_object(value_node, deep=deep)
            return result

        UniqueLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, mapping)
        value = yaml.load(raw, Loader=UniqueLoader)
        if (type(value) is not dict or value.get('kind') != 'KubeletConfiguration'
                or value.get('apiVersion') != 'kubelet.config.k8s.io/v1beta1'
                or type(value.get('containerRuntimeEndpoint')) is not str
                or not value['containerRuntimeEndpoint'].startswith('unix:///')):
            raise ValueError('local_runtime_kubelet_config_endpoint_invalid')
        configured_endpoint = value['containerRuntimeEndpoint']
        if endpoint is not None and endpoint != configured_endpoint:
            raise ValueError('local_runtime_kubelet_endpoint_conflict')
        return configured_endpoint, (*identity(after), hashlib.sha256(raw).hexdigest())

    @staticmethod
    def _identity(policy, *, deadline_at):
        import os
        import stat
        import hashlib
        import socket as sockets
        from pathlib import Path
        def check():
            if (not isinstance(deadline_at, datetime) or deadline_at.tzinfo is None
                    or datetime.now(timezone.utc) >= deadline_at):
                raise ValueError('local_runtime_deadline_expired')
        check()
        if os.name != 'posix' or not Path('/proc/sys/kernel/random/boot_id').is_file():
            raise ValueError('local_ubuntu_runtime_required')
        boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
        endpoint = policy['runtimeEndpoint']
        if not endpoint.startswith('unix:///') or '?' in endpoint or '#' in endpoint:
            raise ValueError('local_runtime_socket_required')
        socket = Path(endpoint[7:])
        binary = Path(policy['crictlPath'])
        if any(not p.is_absolute() or p.is_symlink() or p.resolve() != p for p in (socket, binary)):
            raise ValueError('local_runtime_source_path_invalid')
        sock, exe = socket.stat(), binary.stat()
        if (not stat.S_ISSOCK(sock.st_mode) or sock.st_mode & 0o002 or sock.st_uid not in (0, os.geteuid())
                or not stat.S_ISREG(exe.st_mode) or exe.st_mode & 0o022 or exe.st_uid not in (0, os.geteuid())
                or not os.access(binary, os.X_OK) or not boot):
            raise ValueError('local_runtime_source_identity_changed')
        # Historical PID/boot/start fields remain schema-checked metadata only.
        # Discover the current process; never resolve /proc/<historical PID>.
        candidates = []
        local_pid_namespace = Path('/proc/self/ns/pid').readlink()
        for process in Path('/proc').iterdir():
            check()
            if not process.name.isdecimal():
                continue
            try:
                executable = process.joinpath('exe').resolve(strict=True)
                # Host /proc also exposes kubelets inside nested kind clusters.
                # This source observes the local host runtime, not those nodes.
                if process.joinpath('ns/pid').readlink() != local_pid_namespace:
                    continue
            except FileNotFoundError:
                continue  # exited or kernel thread, never a positive candidate
            if executable.name == 'kubelet':
                candidates.append((process, executable))
        if len(candidates) != 1:
            raise ValueError('local_runtime_kubelet_missing_or_ambiguous')
        process, executable = candidates[0]
        stat_text = process.joinpath('stat').read_text()
        start = int(stat_text.rsplit(')', 1)[1].split()[19])
        raw_args = process.joinpath('cmdline').read_bytes()
        args = raw_args.decode().rstrip('\x00').split('\x00')
        def flag(name):
            values = [arg.split('=', 1)[1] for arg in args if arg.startswith(name + '=')]
            values.extend(args[i+1] for i, arg in enumerate(args[:-1]) if arg == name)
            if len(values) > 1 or name in args[-1:]:
                raise ValueError('local_runtime_kubelet_scope_ambiguous')
            return values[0] if values else None
        kube_endpoint, config_identity = LocalRuntimeAbsenceSource._kubelet_endpoint(policy, args)
        executable_before = executable.stat()
        if (start <= 0 or executable.name != 'kubelet'
                or not stat.S_ISREG(executable_before.st_mode) or executable_before.st_mode & 0o022
                or executable_before.st_uid not in (0, os.geteuid()) or not os.access(executable, os.X_OK)
                or not kube_endpoint or not kube_endpoint.startswith('unix:///')
                or Path(kube_endpoint[7:]).resolve() != socket
                or (flag('--hostname-override') or sockets.gethostname()).lower() != policy['nodeName'].lower()):
            raise ValueError('local_runtime_kubelet_binding_changed')
        def stamp(info):
            return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns,
                    info.st_uid, info.st_mode)
        if (int(process.joinpath('stat').read_text().rsplit(')', 1)[1].split()[19]) != start
                or process.joinpath('cmdline').read_bytes() != raw_args
                or process.joinpath('exe').resolve(strict=True) != executable
                or process.joinpath('ns/pid').readlink() != local_pid_namespace
                or stamp(executable.stat()) != stamp(executable_before)
                or stamp(socket.stat()) != stamp(sock) or stamp(binary.stat()) != stamp(exe)
                or Path('/proc/sys/kernel/random/boot_id').read_text().strip() != boot):
            raise ValueError('local_runtime_identity_changed_during_probe')
        check()
        return (boot, int(process.name), start, str(socket), stamp(sock), str(binary), stamp(exe),
                str(executable), stamp(executable_before), config_identity, hashlib.sha256(raw_args).hexdigest())

    def current_identity(self, *, deadline_at):
        policy = self._policy()
        identity = self._identity(policy, deadline_at=deadline_at)
        if self._policy() != policy:
            raise ValueError('local_runtime_policy_changed_during_probe')
        if datetime.now(timezone.utc) >= deadline_at:
            raise ValueError('local_runtime_deadline_expired')
        return identity

    @staticmethod
    def _identity_unchanged(policy, identity, *, deadline_at):
        """Cheap same-cut check only; entry and mutation boundaries need full discovery."""
        from pathlib import Path
        import hashlib
        def check():
            if (not isinstance(deadline_at, datetime) or deadline_at.tzinfo is None
                    or datetime.now(timezone.utc) >= deadline_at):
                raise ValueError('local_runtime_deadline_expired')
        check()
        if type(identity) is not tuple or len(identity) != 11:
            raise ValueError('local_runtime_identity_required')
        boot, pid, start, socket, sock, binary, exe, executable, kube, config, args_hash = identity
        def stamp(path):
            s = Path(path).stat()
            return (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns, s.st_uid, s.st_mode)
        process = Path('/proc') / str(pid)
        args = process.joinpath('cmdline').read_bytes()
        if (Path('/proc/sys/kernel/random/boot_id').read_text().strip() != boot
                or process.joinpath('ns/pid').readlink() != Path('/proc/self/ns/pid').readlink()
                or int(process.joinpath('stat').read_text().rsplit(')', 1)[1].split()[19]) != start
                or str(process.joinpath('exe').resolve(strict=True)) != executable
                or hashlib.sha256(args).hexdigest() != args_hash
                or stamp(socket) != sock or stamp(binary) != exe or stamp(executable) != kube
                or LocalRuntimeAbsenceSource._kubelet_endpoint(policy, args.decode().rstrip('\x00').split('\x00'))[1] != config):
            raise ValueError('local_runtime_evidence_incarnation_changed')
        check()

    def require_current(self, identity, *, deadline_at):
        if not identity or self.current_identity(deadline_at=deadline_at) != identity:
            raise ValueError('local_runtime_evidence_incarnation_changed')

    @staticmethod
    def _read(policy, command, deadline_at):
        import subprocess
        remaining = (deadline_at - datetime.now(timezone.utc)).total_seconds()
        if remaining <= 0:
            raise ValueError('local_runtime_deadline_expired')
        from backend.onprem.runtime.ue.kubernetes import native_read
        result = native_read(subprocess.run, [policy['crictlPath'], '--runtime-endpoint', policy['runtimeEndpoint'],
            '--timeout', str(max(1, math.ceil(remaining))) + 's', *command],
            capture_output=True, text=True, timeout=remaining, check=False)
        if result.returncode or len(result.stdout) > 16 * 1024 * 1024:
            raise ValueError('local_runtime_read_unavailable')
        if command == ('version',):
            names = {'Version': 'version', 'RuntimeName': 'runtimeName',
                     'RuntimeVersion': 'runtimeVersion', 'RuntimeApiVersion': 'runtimeApiVersion'}
            value = {}
            for line in result.stdout.splitlines():
                pair = line.split(':', 1)
                if len(pair) != 2 or pair[0] not in names or names[pair[0]] in value or not pair[1].strip():
                    raise ValueError('local_runtime_version_response_invalid')
                value[names[pair[0]]] = pair[1].strip()
            if set(value) != set(names.values()):
                raise ValueError('local_runtime_version_response_incomplete')
        else:
            value = json.loads(result.stdout)
        if type(value) is not dict:
            raise ValueError('local_runtime_response_invalid')
        return value

    def _runtime_cut(self, policy, deadline_at):
        version = self._read(policy, ('version',), deadline_at)
        if any(version.get(k) != policy[p] for k, p in (('runtimeName', 'runtimeName'),
                ('runtimeVersion', 'runtimeVersion'), ('runtimeApiVersion', 'runtimeApiVersion'))):
            raise ValueError('local_runtime_version_changed')
        sandboxes = self._read(policy, ('pods', '-o', 'json'), deadline_at).get('items')
        containers = self._read(policy, ('ps', '--all', '-o', 'json'), deadline_at).get('containers')
        if type(sandboxes) is not list or type(containers) is not list:
            raise ValueError('local_runtime_full_lists_missing')
        pods, seen, process_ids = {}, set(), set()
        for sandbox in sandboxes:
            if type(sandbox) is not dict or type(sandbox.get('metadata')) is not dict:
                raise ValueError('local_runtime_sandbox_identity_unknown')
            meta = sandbox['metadata']
            identifier = sandbox.get('id')
            if (type(identifier) is not str or not identifier or identifier in seen
                    or any(type(meta.get(k)) is not str or not meta[k] for k in ('name', 'namespace', 'uid'))
                    or sandbox.get('state') not in ('SANDBOX_READY', 'SANDBOX_NOTREADY')
                    or type(meta.get('attempt')) is not int or meta['attempt'] < 0):
                raise ValueError('local_runtime_sandbox_identity_unknown')
            seen.add(identifier)
            pods[identifier] = (meta['namespace'], meta['name'], meta['uid'], sandbox['state'], meta['attempt'])
        processes = []
        for container in containers:
            identifier, parent = container.get('id'), container.get('podSandboxId')
            if (type(identifier) is not str or not identifier or identifier in process_ids or parent not in pods
                    or container.get('state') not in ('CONTAINER_CREATED', 'CONTAINER_RUNNING', 'CONTAINER_EXITED', 'CONTAINER_UNKNOWN')):
                raise ValueError('local_runtime_container_identity_unknown')
            process_ids.add(identifier)
            processes.append((identifier, parent, container['state']))
        return dict(version=version, sandboxes=sorted(pods.items()), containers=sorted(processes))

    def capture(self, *, commission, inventory, journal_sources, manifest_binding, deadline_at,
                bootstrap_parent_bindings=None, resident_bindings=(), preceding_native=None,
                include_configmaps=False):
        arguments = dict(commission=commission, inventory=inventory, journal_sources=journal_sources,
                         manifest_binding=manifest_binding, deadline_at=deadline_at,
                         bootstrap_parent_bindings=bootstrap_parent_bindings,
                         resident_bindings=resident_bindings, preceding_native=preceding_native,
                         include_configmaps=include_configmaps)
        try:
            return self._capture_once(**arguments)
        except NativeCensusFenceUnavailable:
            if datetime.now(timezone.utc) >= deadline_at:
                raise
            logging.getLogger(__name__).warning('Recollecting complete physical bootstrap watch cut')
            return self._capture_once(**arguments)

    def _capture_once(self, *, commission, inventory, journal_sources, manifest_binding, deadline_at,
                      bootstrap_parent_bindings, resident_bindings, preceding_native, include_configmaps):
        from datetime import timedelta
        from contextlib import ExitStack
        from backend.onprem.runtime.sources.capture_timing import timed_capture_call
        from backend.onprem.core.journal_sources import CAPACITY_JOURNAL_SOURCES
        from backend.onprem.runtime.resources.bootstrap_window import (
            CapacityJournalSource,
            fenced_capacity_journals,
        )
        from backend.onprem.runtime.resources.capacity_claims import _additional_capacity_claims
        from pathlib import Path
        if (type(inventory) is not NativeCityInventory or type(journal_sources) is not dict
                or set(journal_sources) != CAPACITY_JOURNAL_SOURCES
                or not isinstance(deadline_at, datetime) or deadline_at.tzinfo is None):
            raise ValueError('local_runtime_capture_scope_required')
        with ExitStack() as scopes:
            timed_capture_call('physical.host_gate', scopes.enter_context, self.host_gate.enter())
            opened = datetime.now(timezone.utc)
            policy = timed_capture_call('physical.policy', self._policy)
            gate_policy = self.host_gate._policy()
            for name, source in journal_sources.items():
                repository = source.repository if type(source) is CapacityJournalSource else source
                if str(Path(repository.path).resolve()) != gate_policy['journalPaths'][name]:
                    raise ValueError('local_runtime_writer_source_not_enrolled')
            if (policy['commissionDigest'] != commission.digest or policy['context'] != commission.context
                    or policy['namespace'] != commission.namespace or inventory.namespace != commission.namespace
                    or inventory.driver.context != commission.context or inventory.policy is None
                    or policy['clusterUid'] != inventory.policy.cluster_uid
                    or policy['namespaceUid'] != inventory.policy.namespace_uid):
                raise ValueError('local_runtime_commission_scope_changed')
            identity = timed_capture_call('physical.identity_opening', self._identity, policy, deadline_at=deadline_at)
            first = {k: timed_capture_call('physical.journal_opening.'+k, v.capacity_census, deadline_at=deadline_at)
                     for k, v in journal_sources.items()}
            runtime = timed_capture_call('physical.cri_opening', self._runtime_cut, policy, deadline_at)
            native = timed_capture_call('physical.inventory', inventory.collect_census, deadline_at=deadline_at, include_owners=True,
                                       include_configmaps=include_configmaps, preceding=preceding_native)
            final_runtime = timed_capture_call('physical.cri_closing', self._runtime_cut, policy, deadline_at)
            last = {k: timed_capture_call('physical.journal_closing.'+k, v.capacity_census, deadline_at=deadline_at)
                    for k, v in journal_sources.items()}
            closure = dict(identityStable=timed_capture_call('physical.identity_closing', self.current_identity, deadline_at=deadline_at) == identity,
                policyStable=self._policy() == policy, runtimeStable=runtime == final_runtime,
                nativeComplete=native.get('complete') is True,
                ownersComplete=native.get('ownersComplete') is True,
                hostComplete=native.get('hostComplete') is True)
            if not all(closure.values()):
                # Booleans only: native objects, identities, policy contents and
                # exception text may contain private deployment information.
                logging.getLogger(__name__).warning('Local runtime capture blocked closure=%s', closure)
                if closure['identityStable'] and closure['policyStable'] and not closure['runtimeStable']:
                    raise LocalRuntimeCaptureChanged('local_runtime_capture_changed_or_incomplete')
                if (closure['identityStable'] and closure['policyStable'] and closure['runtimeStable']
                        and _only_watch_fence_unavailable(native)):
                    # A second full cut cannot mask a writer journal change in the first.
                    fenced_capacity_journals({k: dict(opening=first[k], closing=last[k]) for k in first}, native)
                    raise NativeCensusFenceUnavailable('local_runtime_capture_changed_or_incomplete')
                raise ValueError('local_runtime_capture_changed_or_incomplete')
            journals = timed_capture_call('physical.journal_fence', fenced_capacity_journals, {k: dict(opening=first[k], closing=last[k]) for k in first}, native)
            gate_policy = self.host_gate._policy()
            if any(journals[k].get('sourcePath') != gate_policy['journalPaths'][k]
                   for k in journals if k != 'city-allocations'):
                raise ValueError('local_runtime_writer_source_not_enrolled')
            nodes = [n for n in native['nodes'] if n['uid'] == policy['nodeUid'] and n['name'] == policy['nodeName']]
            if (len(nodes) != 1 or nodes[0]['boot_id'] != identity[0]
                    or len(inventory.policy.backing) != 1
                    or inventory.policy.backing[0]['backing_uid'] != policy['nodeUid']):
                raise ValueError('local_runtime_backing_identity_changed')
            node = nodes[0]
            pods = {p['uid']: p for p in native['pods']}
            claims = timed_capture_call('physical.capacity_claims', _additional_capacity_claims, journals, namespace_pods=native['pods'], pods=pods,
                node=node, commission=commission, classifications={},
                bootstrap_parent_bindings=bootstrap_parent_bindings)
            city = journals['city-allocations']
            pending = [c for c in city.get('deployment_claims',[]) if c['status'] in {'held','dispatch_unknown'}]
            replacement_claims = {}
            unsent_infrastructure = {}
            repository = journal_sources['city-allocations']
            repository = repository.repository if type(repository) is CapacityJournalSource else repository
            for declared in pending:
                actual = repository.deployment_claim(declared['id'])
                if (actual is None or any(actual.get(k) != declared.get(k) for k in
                        ('id','revision','status','owner_kind','owner_ref','operation_id','target_key','site_id',
                         'backing_id','backing_uid','cpu_millicores','memory_bytes'))
                        or actual['payload']['request']['request_digest'] != declared['payload']['request_digest']):
                    raise ValueError('local_runtime_pending_writer_requires_reconciliation')
                if _unsent_bootstrap_infrastructure_claim(commission, actual):
                    # `held` is written before claim_deployment_dispatch flips it
                    # to dispatch_unknown, so no CREATE was ever sent for it. Its
                    # envelope stays charged and reserve_deployment renews it
                    # only from this new complete cut; absence is checked below.
                    unsent_infrastructure[actual['id']] = actual
                    continue
                if bootstrap_resident_replacement(commission,actual) is None:
                    raise ValueError('local_runtime_pending_writer_requires_reconciliation')
                replacement_claims[actual['id']] = actual
            if claims or city.get('reservations'):
                raise ValueError('local_runtime_pending_writer_requires_reconciliation')
            mapping = manifest_binding
            contract = commission.compiled['compiledCity']
            if (type(mapping) is not dict or mapping.get('schemaVersion') != 'cityverse.rendered-observation-mapping/v1'
                    or mapping.get('mappingDigest') != digest({k: v for k, v in mapping.items() if k != 'mappingDigest'})
                    or mapping.get('namespace') != commission.namespace
                    or any(mapping.get(k) != contract[k] for k in ('configDigest', 'configRevision'))
                    or mapping.get('runtimeProfileDigest') != contract['runtimeProfile']['digest']):
                raise ValueError('local_runtime_manifest_scope_changed')
            runtime_pods = tuple(sorted((row[1], row[2], row[3]) for _, row in runtime['sandboxes']
                                       if row[0] == commission.namespace))
            native_names = {p['name'] for p in native['pods']}
            runtime_names = {p[0] for p in runtime_pods}
            controllers = [c for rows in native['controllers'].values() for c in rows]
            expected = {entry['componentId'] for entry in mapping['workloads']}
            deployed = {cell['id'] for cell in deployed_gnb_cells(commission.compiled)}
            if (expected != {c['name'] for c in commission.compiled['compiledCity']['coreComponents']} | deployed
                    or len(expected) != len(mapping['workloads'])):
                raise ValueError('local_runtime_manifest_targets_changed')
            absent = []
            for entry in mapping['workloads']:
                name = entry['workloadName']
                # Prefix is conservative: retained old sandbox incarnations,
                # terminating Pods and deployment ReplicaSets all block absence.
                named = lambda candidate: candidate == name or candidate.startswith(name + '-')
                if not (any(named(p) for p in native_names | runtime_names)
                        or any(named(c['name']) for c in controllers)):
                    absent.append(entry['componentId'])
            for claim in unsent_infrastructure.values():
                # A never-dispatched hold must have no native or CRI trace at all;
                # anything present means another writer and stays unreconciled.
                name = claim['payload']['request']['manifest']['metadata']['name']
                named = lambda candidate: candidate == name or candidate.startswith(name + '-')
                if (any(named(p) for p in native_names | runtime_names)
                        or any(named(c['name']) for c in controllers)):
                    raise ValueError('local_runtime_pending_writer_requires_reconciliation')
            if (type(resident_bindings) is not tuple
                    or any(type(row) is not tuple or len(row) != 2
                           or any(type(v) is not str or not v for v in row) for row in resident_bindings)
                    or len({r[0] for r in resident_bindings}) != len(resident_bindings)
                    or len({r[1] for r in resident_bindings}) != len(resident_bindings)
                    or {r[1] for r in resident_bindings} != {b.supi for b in commission.bindings}):
                raise ValueError('local_runtime_resident_mapping_required')
            absent_ues = tuple(sorted(name for name, _ in resident_bindings
                                     if name not in native_names | runtime_names))
            retired_ues = set()
            for claim in replacement_claims.values():
                replacement = claim['payload']['resident_replacement']
                name = claim['payload']['request']['manifest']['metadata']['name']
                old_uid = replacement['old_uid']
                retained = [(identifier,row) for identifier,row in runtime['sandboxes']
                    if row[:3] == (commission.namespace,name,old_uid)]
                if (old_uid not in pods and retained and all(row[3] == 'SANDBOX_NOTREADY'
                        and all(state == 'CONTAINER_EXITED' for _,parent,state in runtime['containers']
                                if parent == identifier) for identifier,row in retained)):
                    retired_ues.add(name)
            expires = min(deadline_at, opened + timedelta(milliseconds=commission.observation_operation_timeout_ms))
            if datetime.now(timezone.utc) >= expires:
                raise ValueError('local_runtime_capture_expired')
            revisions = tuple(sorted((k, v['revision']) for k, v in journals.items()))
            policy_id = digest(policy)
            ref = digest(dict(policy=policy_id, identity=identity, runtime=runtime,
                native=native['evidenceRef'], journals=revisions, opened=opened.isoformat()))
            return RuntimeAbsenceReceipt(commission.digest, ref, opened.timestamp(), expires.timestamp(),
                tuple(sorted(absent)), absent_ues, runtime_pods, json.dumps(native, sort_keys=True), revisions,
                (ref, native['evidenceRef'], policy['migrationEvidenceRef'], policy_id), identity,
                tuple(sorted((identifier,row[1],row[2],row[3],row[4]) for identifier,row in runtime['sandboxes']
                             if row[0] == commission.namespace)),
                tuple(row for row in runtime['containers'] if row[1] in {identifier for identifier,pod in
                    runtime['sandboxes'] if pod[0] == commission.namespace}),tuple(sorted(retired_ues)))
