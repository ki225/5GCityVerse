"""Resolve the installed city's subscriber roster and WebConsole endpoint."""
import base64
import ipaddress
import json
from pathlib import Path
import sys
import time

from backend.onprem.operations.deployment.commission_city import Cluster
from backend.onprem.runtime.sources.bootstrap_configuration import (
    DeploymentSourcesConfiguration,
    load_commission,
    observation_document,
)
from backend.onprem.domain.intents.bootstrap_continuation import require
from backend.onprem.runtime.sources.bootstrap_population_reader import credentials
from backend.onprem.operations.provisioning.subscribers import roster_indices


def wait_for_endpoint(cluster, seconds):
    deadline = time.monotonic() + seconds
    waiting = False
    while True:
        endpoints = cluster.get('Endpoints', 'webui-service') or {}
        if any(s.get('addresses') for s in endpoints.get('subsets', [])):
            return
        remaining = deadline - time.monotonic()
        require(remaining > 0, 'WebConsole has no ready endpoint; check the initial core deployment')
        if not waiting:
            print('Waiting for the commissioned WebConsole endpoint...', file=sys.stderr, flush=True)
            waiting = True
        time.sleep(min(10, remaining))


def resolve(environment_file, kubeconfig, wait_seconds=0):
    environment = observation_document({'path': str(Path(environment_file).resolve(strict=True))})
    commission = load_commission(environment['CITYVERSE_BOOTSTRAP_COMMISSION_FILE'])
    root = DeploymentSourcesConfiguration(environment['CITYVERSE_DEPLOYMENT_SOURCES_FILE'], commission).read()
    source = observation_document(root['bootstrapSubscriptions'])
    plan = observation_document(root['deploymentPlan'])
    require(source['commissionDigest'] == plan['commissionDigest'] == commission.digest
            and source['context'] == commission.context and source['namespace'] == commission.namespace,
            'Subscriber source belongs to a different commission')
    cluster = Cluster(kubeconfig, commission.context, commission.namespace)

    def verified(kind, name, expected_uid):
        obj = cluster.get(kind, name)
        require(obj and expected_uid and obj['metadata']['uid'] == expected_uid
                and not obj['metadata'].get('deletionTimestamp'),
                f'Commissioned {kind}/{name} identity changed')
        return obj

    wait_for_endpoint(cluster, wait_seconds)
    # Recheck the routing and credentials after the potentially long cold start.
    verified('Namespace', 'kube-system', source['clusterUid'])
    verified('Namespace', commission.namespace, source['namespaceUid'])
    secret = verified('Secret', 'cityverse-ue-credentials', source['credentialsSecretUid'])
    groups = credentials(Path(source['credentialsFile']['path']))
    require(groups == json.loads(base64.b64decode(secret['data']['groups.json'], validate=True)),
            'Subscriber groups differ from the commissioned UE Secret')
    reference, = [r['observedObject'] for r in plan['retained']
                  if (r['kind'], r['name']) == ('Service', 'webui-service')]
    pinned = observation_document(reference)
    service = verified('Service', 'webui-service', pinned['metadata']['uid'])
    for key in ('clusterIP', 'ports', 'selector'):
        require(service['spec'][key] == pinned['spec'][key], 'Commissioned WebConsole routing changed')
    address = ipaddress.IPv4Address(service['spec']['clusterIP'])
    port, = [p['port'] for p in service['spec']['ports'] if p['name'] == 'http' and p['protocol'] == 'TCP']
    indices = roster_indices({'entries': [
        {'supi': b.supi, 'credentialGroup': b.credential_group} for b in commission.bindings]})
    return f'http://{address}:{port}', groups, indices
