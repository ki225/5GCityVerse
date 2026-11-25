"""Shared read-only Kubernetes resource projection for scenario queries."""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import math
import re
import time


def _seconds(value):
    if type(value) in (int, float) and math.isfinite(value):
        return float(value)
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
        if parsed.tzinfo is not None:
            return parsed.timestamp()
    raise ValueError('Invalid observation timestamp')


def _quantity(value, *, cpu=False):
    if not isinstance(value, str):
        return None
    match = re.fullmatch(r'([0-9]+(?:\.[0-9]+)?)(n|u|m|Ki|Mi|Gi|Ti|K|M|G|T)?', value)
    if not match:
        return None
    scale = {None: 1, 'n': 1e-9, 'u': 1e-6, 'm': .001,
             'Ki': 1024, 'Mi': 1024**2, 'Gi': 1024**3, 'Ti': 1024**4,
             'K': 1000, 'M': 1000**2, 'G': 1000**3, 'T': 1000**4}[match[2]]
    if cpu and match[2] not in (None, 'n', 'u', 'm'):
        return None
    return float(match[1]) * scale


def _empty(status):
    return {'source': 'get_k8s_resource_usage', 'observed_at': None, 'status': status,
            'scope': 'shared-workloads-not-slice-attributed',
            'cpu': {'usage_cores': None}, 'memory': {'usage_bytes': None},
            'workloads': [], 'missing_fields': ['measurement_timestamp_or_samples']}


def resource_snapshot(driver, *, clock=time.time):
    """Preserve Pod incarnation and metric clock checks without an agent view."""
    if driver is None:
        return _empty('not_configured')
    try:
        pods = driver.kubectl('get', 'pods', '-o', 'json').get('items', [])
        path = f'/apis/metrics.k8s.io/v1beta1/namespaces/{driver.namespace}/pods'
        metrics = driver.kubectl('get', '--raw', path).get('items', [])
        by_name = {pod.get('metadata', {}).get('name'): pod for pod in pods}
        if len(by_name) != len(pods):
            return _empty('unavailable')
        result = _empty('available')
        result['missing_fields'] = []
        timestamps = []
        for item in metrics[:100]:
            meta = item.get('metadata', {})
            pod = by_name.get(meta.get('name'))
            if pod is None:
                continue
            pod_meta = pod.get('metadata', {})
            uid = pod_meta.get('uid')
            if not uid or (meta.get('uid') is not None and meta['uid'] != uid):
                continue
            identity = 'uid_matched' if meta.get('uid') == uid else 'unverified'
            if meta.get('uid') is None:
                try:
                    window = re.fullmatch(r'([0-9]+(?:\.[0-9]+)?)(ms|s|m)', item.get('window', ''))
                    seconds = float(window[1]) * {'ms': .001, 's': 1, 'm': 60}[window[2]] if window else None
                    if seconds is not None and _seconds(item['timestamp']) - seconds >= _seconds(pod_meta['creationTimestamp']):
                        identity = 'creation_time_fenced'
                except (ValueError, TypeError, KeyError):
                    pass
            observed = item.get('timestamp')
            try:
                timestamps.append(_seconds(observed))
            except (ValueError, TypeError):
                result['missing_fields'].append('measurement_timestamp_or_samples')
            name = (pod_meta.get('labels', {}).get('app.kubernetes.io/name') or pod_meta.get('name', '')).lower()
            role = next((nf for nf in ('amf', 'smf', 'upf', 'nrf', 'nssf', 'pcf', 'ausf', 'udm', 'udr', 'nef', 'chf')
                         if re.search(r'(?:^|[-_])' + nf + r'(?:$|[-_])', name)), None)
            specs = {row.get('name'): row.get('resources', {}) for row in pod.get('spec', {}).get('containers', [])}
            for container in item.get('containers', []):
                resources = specs.get(container.get('name'), {})
                requests, limits = resources.get('requests') or {}, resources.get('limits') or {}
                valid = identity in {'uid_matched', 'creation_time_fenced'}
                result['workloads'].append({
                    'workload_ref': 'pod:' + hashlib.sha256(str(uid).encode()).hexdigest()[:16],
                    'nf_type': role, 'observed_at': observed, 'identity_status': identity,
                    'container': container.get('name'),
                    'cpu_usage_cores': _quantity(container.get('usage', {}).get('cpu'), cpu=True) if valid else None,
                    'cpu_request_cores': _quantity(requests.get('cpu'), cpu=True),
                    'cpu_limit_cores': _quantity(limits.get('cpu'), cpu=True),
                    'memory_usage_bytes': _quantity(container.get('usage', {}).get('memory')) if valid else None,
                    'memory_request_bytes': _quantity(requests.get('memory')),
                    'memory_limit_bytes': _quantity(limits.get('memory')),
                    'cpu_throttling': None, 'shared': True})
        if timestamps and len(timestamps) == len(metrics):
            oldest = min(timestamps)
            if not -1 <= clock() - oldest <= 120:
                result['status'] = 'stale'
            result['observed_at'] = datetime.fromtimestamp(oldest, timezone.utc).isoformat()
        else:
            result['missing_fields'].append('measurement_timestamp_or_samples')
        for name, field, target in (('cpu', 'cpu_usage_cores', 'usage_cores'),
                                    ('memory', 'memory_usage_bytes', 'usage_bytes')):
            values = [row[field] for row in result['workloads']]
            if values and all(type(value) in (int, float) and math.isfinite(value) for value in values):
                result[name][target] = sum(values)
            else:
                result['missing_fields'].append(field)
        if result['status'] == 'available' and (not result['workloads'] or result['missing_fields']):
            result['status'] = 'partial'
        return result
    except Exception:
        return _empty('unavailable')
