"""Only a bounded, read-only current-Pod evidence snapshot is served."""
import io
import json
from unittest.mock import patch

from backend.onprem.api.evidence_endpoint import snapshot


def test_gnb_snapshot_combines_config_native_api_and_kernel_sctp():
    config = {'gnb': {'gnbName': 'cv-fru-embb', 'ranN2Ip': '172.22.2.31'}}
    info = {'gnbInfo': {'gnbName': 'cv-fru-embb', 'ranUeList': []}}
    def read(path, encoding=None):
        return 'association\n' if str(path).replace('\\', '/').endswith('/proc/net/sctp/assocs') else json.dumps(config)
    with patch('backend.onprem.api.evidence_endpoint.Path.read_text', autospec=True,
               side_effect=read), patch('backend.onprem.api.evidence_endpoint.urllib.request.urlopen',
               return_value=io.BytesIO(json.dumps(info).encode())) as transport:
        evidence = snapshot('gnb')
    assert evidence['schemaVersion'] == 'cityverse.ran-evidence/v1'
    assert evidence['role'] == 'gnb' and evidence['config'] == config['gnb']
    assert evidence['info'] == info and evidence['sctp'] == 'association\n'
    assert evidence['observedAt'].endswith('Z')
    assert transport.call_args.args[0] == 'http://127.0.0.1:40104/api/gnb/info'


def test_amf_snapshot_does_not_read_gnb_api_or_config():
    with patch('backend.onprem.api.evidence_endpoint.Path.read_text', return_value='association\n') as read, \
            patch('backend.onprem.api.evidence_endpoint.urllib.request.urlopen') as transport:
        evidence = snapshot('amf')
    assert evidence['role'] == 'amf' and evidence['sctp'] == 'association\n'
    assert 'config' not in evidence and 'info' not in evidence
    assert read.call_count == 1 and transport.call_count == 0
