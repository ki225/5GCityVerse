#!/usr/bin/env python3
"""Normalize Helm output and mark upstream workloads with virtual compute sites.

Null nodeSelector values and unsupported imagePullSecrets are removed. Physical
site selectors, hostname selectors and ConfigMap data retain their semantics.
"""
import sys
import json
import hashlib
import re
import yaml


def normalize(value):
    if isinstance(value, dict):
        # Public/local images only: strip unused private-registry support from
        # the vendored dependency, without modifying its external source.
        value.pop('imagePullSecrets', None)
        selector = value.get('nodeSelector')
        if isinstance(selector, dict):
            value['nodeSelector'] = {key: item for key, item in selector.items() if item is not None}
        for child in value.values():
            normalize(child)
    elif isinstance(value, list):
        for child in value:
            normalize(child)
    return value


def add_upstream_site_labels(documents):
    inventory = [doc for doc in documents if doc.get('kind') == 'ConfigMap'
        and doc.get('metadata', {}).get('name') == 'cityverse-virtual-sites']
    if len(inventory) != 1:
        raise ValueError('Exact virtual-site inventory required')
    payload = json.loads(inventory[0]['data']['virtual-sites.json'])
    sites = {site['siteId'] for site in payload['sites']}
    desired = {item['workloadId']: item for item in payload['fixedWorkloads']}
    for doc in documents:
        if doc.get('kind') not in {'Deployment', 'StatefulSet'}:
            continue
        name = doc.get('metadata', {}).get('name', '')
        if desired.get(name, {}).get('kind') not in {'AMF', 'AUSF', 'NRF', 'PCF', 'UDM', 'UDR', 'WEBUI', 'MongoDB'}:
            continue
        pod = doc['spec']['template']
        site = desired[name]['computeSiteId']
        if site not in sites:
            raise ValueError(f'Unknown upstream compute site for {name}')
        for meta in (doc['metadata'], pod['metadata']):
            meta.setdefault('annotations', {})['cityverse.io/site'] = site
            labels = meta.setdefault('labels', {})
            existing = labels.get('cityverse.io/compute-site-id')
            if existing not in (None, site):
                raise ValueError(f'Conflicting compute site for {name}')
            labels['cityverse.io/compute-site-id'] = site
            labels['cityverse.io/site'] = site
        selector = pod['spec'].get('nodeSelector', {})
        if 'cityverse.io/site' in selector:
            selector['cityverse.io/site'] = site
    return documents


def prepare(documents):
    """Merge declarations for the upstream AMF's missing sidecar extension."""
    documents = [normalize(doc) for doc in documents if doc is not None]
    contracts = [doc for doc in documents if doc.get('kind') == 'ConfigMap'
        and doc.get('metadata', {}).get('name') == 'cityverse-bootstrap-contract']
    if contracts:
        endpoint = contracts[0]['metadata'].get('annotations', {}).get('cityverse.io/nf-otlp-endpoint')
        if endpoint:
            for doc in documents:
                if doc.get('kind') != 'Deployment':
                    continue
                for container in doc['spec']['template']['spec']['containers']:
                    if re.match(r'^docker\.io/cityverse/(amf|ausf|nrf|nssf|pcf|smf|udm|udr|upf)[:@]', container['image']):
                        container.setdefault('env', []).extend([
                            {'name': 'OTEL_EXPORTER_OTLP_ENDPOINT', 'value': endpoint},
                            {'name': 'CITYVERSE_NF_POD', 'valueFrom': {'fieldRef': {'fieldPath': 'metadata.name'}}},
                        ])
        contract = json.loads(contracts[0]['data']['bootstrap.json'])
        services = contract['serviceCatalog'].values()
        snssais = [{'sst': sst, 'sd': sd} for sst, sd in sorted(
            {(service['sst'], service['sd']) for service in services})]
        dnns = sorted({service['dnn'] for service in services})
        config_digests = {}
        for doc in documents:
            if doc.get('kind') != 'ConfigMap' or 'amfcfg.yaml' not in doc.get('data', {}):
                continue
            config = yaml.safe_load(doc['data']['amfcfg.yaml'])
            for plmn in config['configuration']['plmnSupportList']:
                plmn['snssaiList'] = snssais
            config['configuration']['supportDnnList'] = dnns
            doc['data']['amfcfg.yaml'] = yaml.safe_dump(config, sort_keys=False)
            config_digests[doc['metadata']['name']] = hashlib.sha256(
                doc['data']['amfcfg.yaml'].encode()).hexdigest()
        for doc in documents:
            if doc.get('kind') != 'Deployment':
                continue
            pod = doc['spec']['template']
            for volume in pod['spec'].get('volumes', []):
                sources = [volume] + volume.get('projected', {}).get('sources', [])
                for source in sources:
                    name = source.get('configMap', {}).get('name')
                    if name in config_digests:
                        pod.setdefault('metadata', {}).setdefault('annotations', {})[
                            'checksum/cityverse-amf-services'] = config_digests[name]
    configs = [doc for doc in documents if doc.get('kind') == 'ConfigMap'
        and doc.get('metadata', {}).get('name') == 'cityverse-ran-evidence-config']
    if not configs:
        return add_upstream_site_labels(documents)
    if len(configs) != 1 or configs[0].get('data', {}).get('schema') != 'cityverse.ran-evidence-config/v1':
        raise ValueError('Exact native RAN evidence configuration required')
    config = configs[0]
    amfs = [doc for doc in documents if doc.get('kind') == 'Deployment'
        and doc.get('metadata', {}).get('namespace') == config['metadata']['namespace']
        and doc.get('metadata', {}).get('labels', {}).get('app.kubernetes.io/name') == 'free5gc-amf']
    if len(amfs) != 1:
        raise ValueError('Exact upstream AMF Deployment required for evidence hook')
    pod = amfs[0]['spec']['template']
    for field, key in (('containers', 'amf-container.json'), ('volumes', 'source-volume.json')):
        item = json.loads(config['data'][key])
        rows = pod['spec'].setdefault(field, [])
        previous = [row for row in rows if row.get('name') == item['name']]
        if previous and previous != [item]:
            raise ValueError('Native AMF evidence declaration conflicts')
        if not previous:
            rows.append(item)
    pod.setdefault('metadata', {}).setdefault('annotations', {})['checksum/ran-evidence'] = config['data']['source-revision']
    return add_upstream_site_labels(documents)


if __name__ == '__main__':
    yaml.safe_dump_all(prepare(yaml.safe_load_all(sys.stdin)),
                       sys.stdout, sort_keys=False)
