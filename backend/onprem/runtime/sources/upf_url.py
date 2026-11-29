"""Fixed native exporter paths for Kubernetes pod and Service proxies."""

UPF_STATE_ENDPOINT = '/v1/upf-state'
UPF_STATE_SUFFIX = ':9081/proxy' + UPF_STATE_ENDPOINT


def upf_state_path(namespace, target, *, service=False):
    identity = f'services/http:{target}' if service else f'pods/{target}'
    return f'/api/v1/namespaces/{namespace}/{identity}{UPF_STATE_SUFFIX}'
