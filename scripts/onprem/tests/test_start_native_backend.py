import importlib.util
import json
from pathlib import Path
import subprocess
from unittest.mock import patch
import pytest

source = Path(__file__).resolve().parents[1] / 'start_native_backend.py'
spec = importlib.util.spec_from_file_location('native_helper_pfcp_test', source)
helper = importlib.util.module_from_spec(spec)
spec.loader.exec_module(helper)


def test_helper_pfcp_preflight_uses_exact_context_and_all_four_proofs():
    expected = {name: {'uid': name} for name in ('upf-embb', 'upf-urllc', 'upf-mmtc', 'upf-v2x')}
    with patch.object(helper.subprocess, 'check_output', return_value=json.dumps({'associations': expected})) as call:
        result = helper.verify_pfcp_associations('pinned-kubectl', 'explicit-config', 'cityverse-kubeadm-lab', 'free5gc-onprem')
    assert result['associations'] == expected
    args = call.call_args.args[0]
    assert args[args.index('--context') + 1] == 'cityverse-kubeadm-lab'
    assert args[args.index('--kubectl') + 1] == 'pinned-kubectl'


def test_helper_pfcp_missing_or_failed_association_cannot_be_ignored():
    with patch.object(helper.subprocess, 'check_output', return_value='{"associations": {}}'):
        with pytest.raises(RuntimeError, match='four'):
            helper.verify_pfcp_associations('kubectl', 'config', 'context', 'namespace')
    with patch.object(helper.subprocess, 'check_output', side_effect=subprocess.CalledProcessError(1, 'preflight')):
        with pytest.raises(subprocess.CalledProcessError):
            helper.verify_pfcp_associations('kubectl', 'config', 'context', 'namespace')


def test_optional_policy_forwards_keep_actual_pcf_port_and_no_collision():
    assert helper.POLICY_FORWARDS['pcf'] == ('cityverse-free5gc-pcf-service', 8080, 18082)
    ports = [row[2] for row in {**helper.FORWARDS, **helper.POLICY_FORWARDS}.values()]
    assert len(ports) == len(set(ports)) == 10


def test_smf_inventory_image_override_requires_exact_immutable_cityverse_digest():
    original = helper.SMF_INVENTORY_IMAGE
    candidate = 'docker.io/cityverse/free5gc-smf@sha256:' + 'a' * 64
    assert helper.validate_smf_inventory_image(original) == original
    assert helper.validate_smf_inventory_image(candidate) == candidate
    for invalid in ('cityverse/free5gc-smf:latest', 'docker.io/cityverse/free5gc-smf:latest',
                    'docker.io/other/free5gc-smf@sha256:' + 'a' * 64,
                    candidate.upper(), candidate + '/suffix'):
        with pytest.raises(SystemExit, match='immutable'):
            helper.validate_smf_inventory_image(invalid)
