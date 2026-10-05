from unittest.mock import patch
import pytest
import kvm_lab

def test_loaded_old_module_never_triggers_build_install_or_unload():
    with patch.object(kvm_lab, 'ssh_node', return_value='0.9.14\n') as call:
        with pytest.raises(SystemExit, match='maintenance'):
            kvm_lab.build_gtp5g()
    assert call.call_count == 1

def test_active_qos_gate_never_triggers_provisioning():
    with patch.object(kvm_lab, 'ssh_node', side_effect=['0.10.1','QoS Enable: 1']) as call:
        with pytest.raises(SystemExit, match='Active QoS'):
            kvm_lab.build_gtp5g()
    assert call.call_count == 2

def test_official_source_pin_is_exact_and_modified_source_rejected():
    assert kvm_lab.GTP5G_COMMIT == 'f6892995e4be4ecec06362505bb54af5b2525897'
    calls=[]
    def ssh(node, command):
        calls.append(command)
        if 'rev-parse' in command:return kvm_lab.GTP5G_COMMIT
        if 'status --porcelain' in command:return ' M src/pfcp/qer.c'
        return ''
    with patch.object(kvm_lab,'ssh_node',side_effect=ssh):
        with pytest.raises(SystemExit,match='modified'):
            kvm_lab.build_gtp5g()
    assert not any('make install' in command or 'rmmod' in command for command in calls)
