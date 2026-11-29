"""Resolve the installed city's subscriber roster and WebConsole endpoint."""
import ipaddress
from pathlib import Path

from backend.onprem.operations.deployment.commission_city import Cluster
from backend.onprem.runtime.sources.bootstrap_configuration import observation_document
from infrastructure.onprem.city_compiler.input import load
from backend.onprem.operations.provisioning.subscribers import credentials, roster_indices


def resolve(environment_file, kubeconfig):
    environment = observation_document({'path': str(Path(environment_file).resolve(strict=True))})
    commission = load(Path(environment['CITYVERSE_BOOTSTRAP_COMMISSION_FILE']))
    root = observation_document({'path': environment['CITYVERSE_DEPLOYMENT_SOURCES_FILE']})
    source = observation_document(root['bootstrapSubscriptions'])
    execution = commission['execution']
    cluster = Cluster(kubeconfig, execution['context'], execution['namespace'])
    groups = credentials(Path(source['credentialsFile']['path']))
    service = cluster.get('Service', 'webui-service')
    if not service:
        raise ValueError('WebConsole Service webui-service is missing')
    address = ipaddress.IPv4Address(service['spec']['clusterIP'])
    port, = [p['port'] for p in service['spec']['ports'] if p['name'] == 'http' and p['protocol'] == 'TCP']
    indices = roster_indices(load(Path(commission['identityMapping']['path'])))
    return f'http://{address}:{port}', groups, indices
