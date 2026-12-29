"""Create rendered resources and wait for their own Pods and protocol endpoints."""
import asyncio
import json
from copy import deepcopy

from backend.onprem.core.operation_step import operation_step
from backend.onprem.domain.evidence.sessions import sctp_associations
from backend.onprem.domain.evidence.registration import BINARY, CAPABILITY, SOCKET, nssai_authorization_ready, ue_exited
from backend.onprem.runtime.resources.kube_cache import KubectlError

WORKLOADS = {'Pod', 'StatefulSet', 'Deployment'}


def nrf_list_ready(result):
    # TS 29.510 §§6.1.3.2.3.1, 6.1.6.2.25: an empty UriList may omit _links.
    if not isinstance(result, dict):
        return False
    count = result.get('totalItemCount')
    links = result.get('_links', {})
    if not isinstance(links, dict) or ('totalItemCount' in result and (type(count) is not int or count < 0)):
        return False
    if count == 0:
        return not links or set(links) == {'self'}
    items = links.get('item')
    return isinstance(items, list) and bool(items) and all(
        isinstance(item, dict) and isinstance(item.get('href'), str) and item['href'] for item in items)


def owned_by(obj, uid):
    return any(ref.get('controller') and ref['uid'] == uid
               for ref in obj['metadata'].get('ownerReferences', []))


def ready_pod(cache, kind, name, uid, *, pod_uid=None):
    obj = cache.get(kind, name, uid=uid)
    if not obj or obj['metadata'].get('deletionTimestamp'):
        return None
    if kind == 'Pod':
        candidates = [obj]
        phase = obj.get('status', {}).get('phase')
        if phase in ('Failed', 'Succeeded'):
            raise RuntimeError(f'Pod/{name} terminated ({phase})')
    else:
        status = obj.get('status', {})
        if (status.get('readyReplicas', 0) < max(1, obj['spec'].get('replicas', 1))
                or status.get('observedGeneration', 0) < obj['metadata'].get('generation', 0)):
            return None
        owners = ([rs['metadata']['uid'] for rs in cache.list('ReplicaSet') if owned_by(rs, uid)]
                  if kind == 'Deployment' else [uid])
        candidates = [pod for pod in cache.list('Pod') if any(owned_by(pod, owner) for owner in owners)]
    return next((pod for pod in candidates if not pod['metadata'].get('deletionTimestamp')
                 and (pod_uid is None or pod['metadata']['uid'] == pod_uid)
                 and any(c['type'] == 'Ready' and c['status'] == 'True'
                         for c in pod.get('status', {}).get('conditions', []))), None)


class BootstrapWorkloads:
    def __init__(self, cache):
        self.cache, self.client = cache, cache.client

    async def ensure(self, manifest):
        doc = deepcopy(manifest)
        meta = doc['metadata']
        kind, name = doc['kind'], meta['name']
        args = ('get', kind, name, '--ignore-not-found', '-o', 'json')
        raw = await self.client.run(*args)
        if not raw.strip():
            try:
                return json.loads(await self.client.run('create', '-f', '-', '-o', 'json', document=doc))
            except KubectlError as error:
                if 'AlreadyExists' not in str(error):
                    raise
                raw = await self.client.run(*args)
        actual = json.loads(raw)
        if actual['metadata'].get('deletionTimestamp'):
            raise RuntimeError(f'{kind}/{name} is terminating')
        return actual

    async def pod(self, workload, timeout):
        kind, meta = workload['kind'], workload['metadata']
        try:
            def ready(cache):
                pod = ready_pod(cache, kind, meta['name'], meta['uid'])
                if not pod and kind == 'Pod' and workload.get('spec', {}).get('restartPolicy') == 'Never':
                    current = cache.get(kind, meta['name'], uid=meta['uid']) or {}
                    for container in current.get('status', {}).get('containerStatuses', []):
                        stopped = container.get('state', {}).get('terminated')
                        if stopped and container['name'] == 'traffic':
                            raise RuntimeError(f"Pod/{meta['name']}/{meta['uid']} traffic exited "
                                               f"{stopped.get('exitCode')} ({stopped.get('reason')})")
                return pod
            return await self.cache.wait_for(ready, timeout)
        except TimeoutError:
            current = self.cache.get(kind, meta['name'], uid=meta['uid']) or {}
            status = current.get('status', {})
            reasons = [c.get('message') or c.get('reason') for c in status.get('conditions', [])
                       if c.get('status') == 'False']
            for container in (*status.get('initContainerStatuses', []), *status.get('containerStatuses', [])):
                state = container.get('state', {})
                reason = (state.get('waiting') or state.get('terminated') or {}).get('reason')
                if reason:
                    reasons.append(f"{container['name']}: {reason}")
            reasons.extend(f'{k}: {v}' for k, v in self.cache.errors.items())
            detail = '. '.join(filter(None, reasons))
            raise TimeoutError(f'{kind}/{meta["name"]} did not become Ready in {timeout:g}s. {detail}'.rstrip()) from None

    async def functional_probe(self, pod, probe, *, ran=False):
        name = pod['metadata']['name']
        if ran:
            if not probe:
                return 'Pod Ready'
            container = pod['spec']['containers'][0]['name']
            try:
                raw = await self.client.run('exec', name, '-c', container, '--', 'cat',
                                            '/proc/net/sctp/assocs', timeout=5)
                peers = sctp_associations(raw)
            except (KubectlError, ValueError, IndexError):
                return 'Pod Ready'
            if any(peer['state'] == 3 and probe['ranN2Ip'] in peer['local']
                   and probe['amfN2Ip'] in peer['remote'] and peer['localPort'] == probe['ranN2Port']
                   and peer['remotePort'] == probe['amfN2Port'] for peer in peers):
                return 'N2 SCTP established'
            raise RuntimeError('gNB has no established N2 SCTP association to its configured AMF')
        if not probe:
            return 'Pod Ready'
        if probe['protocol'] == 'mongodb-ping':
            raw = await self.client.run('exec', name, '-c', probe['containerName'], '--', 'mongosh',
                '--quiet', '--port', str(probe['port']), '--eval',
                'print(JSON.stringify(db.getSiblingDB("admin").runCommand({ping:1,maxTimeMS:3000})))', timeout=6)
            if json.loads(raw).get('ok') == 1:
                return 'MongoDB ping'
        elif probe['protocol'] == 'nrf-http':
            route = (f'/api/v1/namespaces/{self.cache.namespace}/pods/{name}:{probe["port"]}/proxy/'
                     'nnrf-nfm/v1/nf-instances?nf-type=NRF&limit=1')
            if nrf_list_ready(json.loads(await self.client.run('get', '--raw', route, timeout=6))):
                return 'NRF NF instances'
        raise RuntimeError(f'{probe["protocol"]} probe not ready')

    async def target(self, documents, probe, ran, timeout):
        workload, = [doc for doc in documents if doc['kind'] in WORKLOADS]
        for doc in documents:
            if doc is not workload:
                await self.ensure(doc)
        actual = await self.ensure(workload)
        pod = await self.pod(actual, timeout)
        deadline = asyncio.get_running_loop().time() + timeout
        while True:
            try:
                source = await self.functional_probe(pod, probe, ran=ran)
                return actual, pod, source
            except (RuntimeError, ValueError) as error:
                if asyncio.get_running_loop().time() >= deadline:
                    raise RuntimeError(f'{pod["metadata"]["name"]}: {error}') from error
                await asyncio.sleep(0.5)
                pod = await self.pod(actual, max(0.1, deadline - asyncio.get_running_loop().time()))

    async def registration(self, manifest, binding, profile, *, replace_uid=None, recover=False):
        name = manifest['metadata']['name']
        raw = await self.client.run('get', 'Pod', name, '--ignore-not-found', '-o', 'json')
        previous = json.loads(raw) if raw.strip() else {}
        meta = previous.get('metadata', {})
        terminal = previous.get('status', {}).get('phase') in ('Failed', 'Succeeded') or ue_exited(previous)
        replace = replace_uid and meta.get('uid') == replace_uid
        if recover and previous:
            # Adopt a healthy matching replacement; replace a stuck or wrong-cell Pod.
            desired = manifest['metadata']['annotations']['cityverse.io/spatial-access']
            actual = meta.get('annotations', {}).get('cityverse.io/spatial-access')
            replace = terminal or replace or desired != actual or not ready_pod(self.cache, 'Pod', name, meta['uid'])
        if terminal or replace or meta.get('deletionTimestamp'):
            annotations = previous['metadata'].get('annotations', {})
            if annotations.get('cityverse.io/supis') != manifest['metadata']['annotations']['cityverse.io/supis']:
                raise RuntimeError(f'Pod/{name} belongs to another UE')
            uid = meta['uid']
            grace = previous.get('spec', {}).get('terminationGracePeriodSeconds', 30)
            with operation_step(f'ue-pod-delete {name}/{uid}'):
                if not meta.get('deletionTimestamp'):
                    options = {'preconditions': {'uid': uid}}
                    if replace_uid or recover or ue_exited(previous):
                        grace = min(grace, (profile.control_timeout_ms + profile.stop_timeout_ms + 999) // 1000)
                        options['gracePeriodSeconds'] = grace
                    await self.client.run('delete', '--raw', f'/api/v1/namespaces/{self.cache.namespace}/pods/{name}',
                                          '-f', '-', document=options)
                await self.cache.wait_for(lambda c: 'Pod' in c.synced and not c.get('Pod', name, uid=uid), grace + 5)
        with operation_step(f'ue-pod-create {name}'):
            pod = await self.ensure(manifest)
        name = pod['metadata']['name']
        uid = pod['metadata']['uid']
        try:
            with operation_step(f'ue-pod-ready {name}/{uid}'):
                await self.pod(pod, profile.registration_timeout_ms / 1000)
            with operation_step(f'ue-nas-registration {name}/{uid}'):
                return await self._registered(pod, binding, profile)
        except (Exception, asyncio.CancelledError) as error:
            error.registration_uid = uid
            if getattr(error, 'operation_step', '').startswith('ue-pod-ready'):
                try:
                    raw = await self.client.run('get', 'events', '--field-selector',
                        f'involvedObject.uid={uid},reason=Unhealthy', '-o', 'json', timeout=3)
                    events = json.loads(raw)['items']
                    if events:
                        last = max(events, key=lambda e: e.get('lastTimestamp') or e.get('eventTime') or '')
                        error.add_note(str(last.get('message', ''))[:240])
                except (RuntimeError, ValueError, KeyError, TimeoutError):
                    pass  # Diagnostics are best-effort; keep the original failure.
            raise

    async def _registered(self, pod, binding, profile):
        name = pod['metadata']['name']
        services = profile.services(binding.supi)
        deadline = asyncio.get_running_loop().time() + profile.registration_timeout_ms / 1000
        while True:
            try:
                raw = await self.client.run('exec', name, '-c', 'ue', '--', BINARY, 'ue-control', 'status',
                    '--socket', SOCKET, '--timeout-ms', str(profile.control_timeout_ms),
                    timeout=profile.control_timeout_ms / 1000 + 1)
            except KubectlError as error:
                reason = str(error)
            else:
                row = json.loads(raw)
                if (row.get('schemaVersion') != 'cityverse.ue-control/v1' or row.get('capability') != CAPABILITY
                        or row.get('supi') != binding.supi):
                    raise ValueError(f'Pod/{name}: unexpected ue-control identity')
                state = row.get('registrationState')
                if state == 'registered':
                    if not nssai_authorization_ready(row, services=services):
                        raise ValueError(f'Pod/{name}: NAS registered with unexpected allowed NSSAI')
                    if not ready_pod(self.cache, 'Pod', name, pod['metadata']['uid']):
                        raise RuntimeError(f'Pod/{name} changed during NAS registration')
                    return dict(podName=name, podUid=pod['metadata']['uid'], allowedNssai=row['allowedNssai'],
                                registrationPduSessionId=row.get('nextPduSessionId') if row.get('sessionState') == 'active' else None,
                                sessionState=row.get('sessionState'), evidenceRef=f'ue-control:{name}:{row["revision"]}')
                reason = f'NAS {state}: {row.get("reason", "")}'
                if state != 'registering':
                    raise RuntimeError(f'Pod/{name}: {reason}')
            if asyncio.get_running_loop().time() >= deadline:
                raise TimeoutError(f'Pod/{name}: {reason}')
            await asyncio.sleep(0.5)
