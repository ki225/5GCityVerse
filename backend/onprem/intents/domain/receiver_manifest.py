"""Normalize the commissioned receiver manifest shared by persistence and evidence checks."""

from copy import deepcopy

from backend.onprem.intents.domain.allocations import AllocationConflict


def receiver_tmpdir_manifest(manifest):
    desired = deepcopy(manifest)
    if desired.get('kind') != 'Pod' or not desired['metadata']['labels'].get('cityverse.io/application-target'):
        raise AllocationConflict('Expected commissioned receiver Pod')
    listeners = [c for c in desired['spec']['containers'] if c.get('command', [])[:2] == ['iperf3', '-s']]
    if not listeners:
        raise AllocationConflict('Receiver has no iperf3 listeners')
    for container in listeners:
        env = container.setdefault('env', [])
        if any(var['name'] == 'TMPDIR' for var in env):
            raise AllocationConflict('Receiver already specifies TMPDIR')
        env.append(dict(name='TMPDIR', value='/dev/shm'))
    return desired
