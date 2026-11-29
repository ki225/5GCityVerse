"""Actual executable checks, deliberately distinct from live 5GC acceptance."""
import json
from pathlib import Path
import subprocess

CAPABILITY = 'cityverse.free-ran-ue.registration-only/v1'
NSSAI_CAPABILITY = 'cityverse.ue-nssai-authorization/v1'
SERVICES = [{'dnn': 'internet', 'sst': 1, 'sd': '000001'}, {'dnn': 'example', 'sst': 2, 'sd': '000002'}]


def check_binary(binary: Path, source: Path, output: Path):
    original = (source / 'config/ue.yaml').read_text()
    if original.count('ue:\n') != 1:
        raise ValueError('Pinned fixture changed')
    def fixture(name, services):
        path = output / (name + '.yaml')
        path.write_text(original.replace('ue:\n', 'ue:\n  authorizedServices: ' + json.dumps(services) + '\n', 1))
        path.chmod(0o600)  # Upstream sample credentials are not output to logs.
        return path
    command = [str(binary), 'ue-managed', '--validate-config', '--socket', '/not-opened/ue.sock',
               '--registration-timeout-ms', '1000', '--control-timeout-ms', '2000', '--stop-timeout-ms', '1000', '--config']
    result = subprocess.run([*command, str(fixture('ue-authorized', SERVICES))], capture_output=True, text=True, check=True)
    expected = dict(capability=CAPABILITY, networkStarted=False, maximumSessions=1,
                    authorizedServices=SERVICES, startupMode='registration-only-v1',
                    sliceAuthorizationCapability=NSSAI_CAPABILITY,
                    requestedNssai=[dict(sst=s['sst'], sd=s['sd']) for s in SERVICES])
    if json.loads(result.stdout) != expected:
        raise ValueError('Managed executable contract differs')
    rejected = []
    for name, services in [('empty', []), ('duplicate', [SERVICES[0], SERVICES[0]]),
                           ('sst-range', [dict(SERVICES[0], sst=256)]), ('missing-sd', [dict(dnn='internet', sst=1)]),
                           ('too-many-slices', [dict(dnn='internet', sst=n, sd='000001') for n in range(9)])]:
        result = subprocess.run([*command, str(fixture('ue-invalid-' + name, services))], capture_output=True, text=True)
        if result.returncode == 0:
            raise ValueError('Executable accepted invalid ' + name)
        rejected.append(name)
    # The real command must exist and fail closed on an absent native socket.
    result = subprocess.run([str(binary), 'ue-control', 'status', '--socket', '/not-opened/ue.sock', '--timeout-ms', '1000'],
                            capture_output=True, text=True)
    if result.returncode == 0:
        raise ValueError('Missing native socket became readiness')
    return dict(configValidation=expected, rejectedConfigurations=rejected, missingSocketRejected=True,
                liveProtocolValidated=False, controlledNASPeerTests='tests.log', imageRuntimeTested=False)
