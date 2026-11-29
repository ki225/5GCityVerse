import json
import os
import re
from pathlib import Path
from backend.onprem.domain.capacity.pod_requests import DEFAULT_REQUESTS, UERequestsProfile


def apply_ue_requests(profile, manifest):
    containers = manifest['spec']['containers']
    for name, expected in DEFAULT_REQUESTS.items():
        matches = [container for container in containers if container['name'] == name]
        if len(matches) != 1 or matches[0].get('resources', {}).get('requests') != expected:
            raise ValueError('Native UE default resource contract changed')
        resources = matches[0]['resources']
        # Preserve the exact native limits; malformed or absent limits fail.
        memory = resources.get('limits', {}).get('memory')
        if (type(memory) is not str or not re.fullmatch(r'[1-9][0-9]*Mi', memory)
                or int(memory[:-2]) < int(expected['memory'][:-2])):
            raise ValueError('Native UE memory limit contract unavailable')
        resources['requests'] = dict(profile.to_dict()['containers'][name])
    manifest['metadata'].setdefault('annotations', {}).update({
        'cityverse.io/resource-profile-id': profile.profile_id,
        'cityverse.io/resource-profile-sha256': profile.digest})
    return manifest


def configured_ue_requests(environment=None):
    env = os.environ if environment is None else environment
    filename = env.get('CITYVERSE_ONPREM_UE_RESOURCE_PROFILE_FILE')
    if filename is None:
        return None
    if not filename:
        raise ValueError('UE resource profile path required')
    path = Path(filename)
    if not path.is_absolute() or path.is_symlink() or not path.is_file():
        raise ValueError('Absolute regular operator UE resource profile required')
    with path.open('rb') as stream:
        raw = stream.read(16_385)
    if len(raw) > 16_384:
        raise ValueError('UE resource profile size exceeds limit')
    return UERequestsProfile.from_dict(json.loads(raw))
