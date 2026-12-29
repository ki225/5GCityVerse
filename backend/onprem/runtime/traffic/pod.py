"""Pinned resident traffic-manager Pod container configuration."""
from __future__ import annotations
import re


PORT = 9084


def manager_container(container, *, image):
    """Configure the existing traffic container, with no extra sidecar."""
    if not isinstance(image, str) or not re.fullmatch(r'[^\s@]+@sha256:[0-9a-f]{64}', image):
        raise ValueError('Traffic manager image must be digest pinned')
    if image.split('@')[0].endswith('/iperf3'):
        raise ValueError('A standalone iperf3 image cannot run the traffic manager')
    container['image'] = image
    container['command'] = ['/usr/local/bin/cityverse-traffic-manager']
    container['env'] = [
        *({'name': key, 'valueFrom': {'fieldRef': {'fieldPath': field}}}
          for key, field in [('POD_UID', 'metadata.uid'), ('POD_NAME', 'metadata.name'),
                             ('POD_NAMESPACE', 'metadata.namespace')]),
    ]
    container['ports'] = [{'name': 'traffic-control', 'containerPort': PORT}]
    container['readinessProbe'] = {'httpGet': {'path': '/healthz', 'port': PORT},
                                   'periodSeconds': 5, 'timeoutSeconds': 2}
    return container
