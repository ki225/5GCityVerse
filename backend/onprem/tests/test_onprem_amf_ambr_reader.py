from copy import deepcopy
from dataclasses import replace
import json
import pytest

from backend.onprem.evidence.amf_ambr_reader import PodBoundAmfReader
from backend.onprem.tests.test_onprem_amf_ambr import fixture, ts


# Actual rendered/live AMF labels captured in exact006-independent-readback-75.json.
# Kept inline so unit tests do not depend on local maintenance artifacts.
PINNED_AMF_LABELS = {'app.kubernetes.io/instance': 'cityverse',
                    'app.kubernetes.io/name': 'free5gc-amf', 'nf': 'amf',
                    'project': 'free5gc'}


def rig(mutate=None):
    raw, expected, _ = fixture()
    pod = {'metadata': {'name': 'amf-one', 'namespace': 'free5gc-onprem', 'uid': 'pod-a',
                       'labels': deepcopy(PINNED_AMF_LABELS)},
           'status': {'phase': 'Running', 'containerStatuses': [{'name': 'amf', 'ready': True,
               'containerID': 'containerd://abc', 'imageID': 'image@sha256:abc', 'restartCount': 0,
               'state': {'running': {'startedAt': ts(1)}}}]}}
    calls, mono = [], [100.0]
    raw['observedAt'] = ts(103)
    def kubectl(args, timeout):
        calls.append((args, timeout))
        assert args[0] == 'get' and 0 < timeout <= 5
        value = deepcopy([{'Supi': expected.supi, 'ueAmbrObservation': raw}] if '--raw' in args else pod)
        if mutate: value = mutate(len(calls), value, mono)
        return json.dumps(value)
    reader = PodBoundAmfReader(kubectl, 'free5gc-onprem', 'amf-one', clock=lambda: 103, monotonic=lambda: mono[0])
    return reader, expected, calls


def test_exact_pod_read_has_no_service_or_mutation_and_no_enforcement_claim():
    reader, expected, calls = rig()
    result = reader.read(expected)
    assert result['available'] and result['ueAmbrMbps'] == {'ul': 5, 'dl': 6}
    assert result['enforcementVerified'] is False
    assert len(calls) == 5
    assert all('/services/' not in str(args) for args, _ in calls)
    assert sum('/pods/amf-one:8080/proxy/' in str(args) for args, _ in calls) == 2


@pytest.mark.parametrize('fault', ['uid', 'restart', 'image', 'container', 'started', 'unready',
                                 'wrong_nf', 'missing_nf', 'wrong_supi', 'stale', 'duplicate', 'network', 'deadline'])
def test_fail_closed_transport_and_payload(fault):
    def mutate(index, value, mono):
        if fault == 'network': raise OSError('untrusted network error')
        if fault == 'deadline': mono[0] = 110
        if index == 3:
            c = value['status']['containerStatuses'][0]
            if fault == 'uid': value['metadata']['uid'] = 'replaced'
            if fault == 'restart': c['restartCount'] = 1
            if fault == 'image': c['imageID'] = 'other'
            if fault == 'container': c['containerID'] = 'other'
            if fault == 'started': c['state']['running']['startedAt'] = ts(102)
            if fault == 'unready': c['ready'] = False
        if index == 2:
            o = value[0]['ueAmbrObservation']
            if fault == 'wrong_nf': o['nfInstanceId'] = 'wrong'
            if fault == 'missing_nf': del o['nfInstanceId']
            if fault == 'wrong_supi': o['supi'] = 'imsi-208930000000002'
            if fault == 'stale': o['observedAt'] = ts(80)
            if fault == 'duplicate': value.append(deepcopy(value[0]))
        return value
    reader, expected, _ = rig(mutate)
    result = reader.read(expected)
    assert result['available'] is False and 'ueAmbrMbps' not in result
    assert result['enforcementVerified'] is False


def test_caller_must_supply_separately_trusted_expected_binding():
    reader, expected, calls = rig()
    assert reader.read(None)['available'] is False and not calls
    assert reader.read(replace(expected, amf_ue_ngap_id='43'))['available'] is False


@pytest.mark.parametrize('at_read', [1, 3, 5])
@pytest.mark.parametrize('labels', [
    {'app.kubernetes.io/name': 'amf', 'nf': 'amf'},
    {'app.kubernetes.io/name': 'free5gc-smf', 'nf': 'amf'},
    {'app.kubernetes.io/name': 'free5gc-amf', 'nf': 'smf'},
    {'app.kubernetes.io/name': 'free5gc-amf'},
    {'nf': 'amf'},
])
def test_both_exact_amf_labels_required_at_every_identity_read(at_read, labels):
    def mutate(index, value, mono):
        if index == at_read:
            value['metadata']['labels'] = deepcopy(labels)
        return value
    reader, expected, calls = rig(mutate)
    result = reader.read(expected)
    assert result['available'] is False and 'ueAmbrMbps' not in result
    assert result['enforcementVerified'] is False
    assert len(calls) == at_read


@pytest.mark.parametrize('direction', ['uplink', 'downlink'])
def test_repeated_context_rate_change_is_not_a_coherent_observation(direction):
    def mutate(index, value, mono):
        if index == 4:
            value[0]['ueAmbrObservation'][direction] = '7 Mbps'
        return value
    reader, expected, _ = rig(mutate)
    result = reader.read(expected)
    assert result['available'] is False
    assert 'ueAmbrMbps' not in result
