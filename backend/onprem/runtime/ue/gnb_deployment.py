def ready(pod):
    meta, status = pod.get('metadata', {}), pod.get('status', {})
    return (bool(meta.get('uid')) and not meta.get('deletionTimestamp') and status.get('phase') == 'Running'
            and any(c.get('type') == 'Ready' and c.get('status') == 'True' for c in status.get('conditions', [])))
