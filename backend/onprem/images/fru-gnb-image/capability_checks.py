"""Offline executable checks; these receipts never imply live NG Setup success."""
import json
from pathlib import Path
import re
import subprocess

CAPABILITY = 'cityverse.free-ran-gnb.snssai-list/v1'


def list_fixture(original: str, items: list[dict[str, str]]) -> str:
    """Replace exactly the pinned upstream singular stanza, not arbitrary YAML."""
    stanza = '  snssaiList: ' + json.dumps(items) + '\n'
    result, count = re.subn(r'^  snssai:\n    sst:[^\n]*\n    sd:[^\n]*\n',
                            lambda _: stanza, original, flags=re.MULTILINE)
    if count != 1:
        raise ValueError('Pinned gNB fixture singular stanza changed')
    return result


def check_binary(binary: Path, source: Path, output: Path) -> dict:
    original = (source / 'config/gnb.yaml').read_text()
    items = [{'sst': '1', 'sd': '000001'}, {'sst': '2', 'sd': '000002'},
             {'sst': '3', 'sd': '000003'}]
    fixture = output / 'gnb-multislice.yaml'
    fixture.write_text(list_fixture(original, items))
    command = [str(binary), 'gnb', '--validate-config', '--config']
    result = subprocess.run([*command, str(fixture)], text=True, capture_output=True, check=True)
    proof = json.loads(result.stdout)
    expected = {'capability': CAPABILITY, 'snssaiList': items,
                'legacySingular': False, 'networkStarted': False}
    if proof != expected:
        raise ValueError('Executable configuration capability proof differs')
    # The executable, not merely the model helper, must reject malformed lists.
    rejected = []
    for name, invalid in [('empty', []), ('duplicate', [items[0], items[0]]),
                          ('out-of-range', [{'sst': '256', 'sd': '000001'}]),
                          ('missing-sd', [{'sst': '1'}])]:
        path = output / ('gnb-invalid-' + name + '.yaml')
        path.write_text(list_fixture(original, invalid))
        bad = subprocess.run([*command, str(path)], text=True, capture_output=True)
        if bad.returncode == 0:
            raise ValueError('Executable accepted invalid ' + name)
        rejected.append(name)
    legacy = subprocess.run([*command, str(source / 'config/gnb.yaml')],
                            text=True, capture_output=True, check=True)
    if json.loads(legacy.stdout).get('legacySingular') is not True:
        raise ValueError('Executable lost explicit legacy migration report')
    return {'configValidation': proof, 'rejectedConfigurations': rejected,
            'legacyMigrationReported': True, 'liveProtocolValidated': False}
