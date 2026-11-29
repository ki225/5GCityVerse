import hashlib
from pathlib import Path

def export_scripts(directory=None):
    from backend.onprem.runtime.traffic.worker import SCRIPT, TUNED_SCRIPT, TUNED_CAPABILITY_SCRIPT
    from backend.onprem.runtime.traffic.worker_process import WORKER_SCRIPT, FREE_RAN_WORKER_SCRIPT, SHARD_WORKER_SCRIPT, FREE_RAN_SHARD_WORKER_SCRIPT
    directory = directory or Path(__file__).resolve().parent
    target = directory / 'scripts'
    target.mkdir(parents=True, exist_ok=True)
    result = {}
    for name, source in [('legacy', SCRIPT), ('tuned', TUNED_SCRIPT), ('batch', WORKER_SCRIPT),
                         ('batch-free-ran', FREE_RAN_WORKER_SCRIPT), ('batch-shard', SHARD_WORKER_SCRIPT),
                         ('batch-shard-free-ran', FREE_RAN_SHARD_WORKER_SCRIPT),
                         ('tuned-capability', TUNED_CAPABILITY_SCRIPT)]:
        raw = source.encode('utf-8')
        (target / (name + '.sh')).write_bytes(raw)
        result[name] = hashlib.sha256(raw).hexdigest()
    return result
