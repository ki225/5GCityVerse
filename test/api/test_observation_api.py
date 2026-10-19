"""Daily observation and LLM failure contracts at the HTTP boundary."""
from datetime import datetime, timezone
from types import SimpleNamespace
from copy import deepcopy
import json
from itertools import count

import pytest

from backend.onprem.integrations.openai.openai_client import OpenAIClient, OpenAIError


def observation():
    return {"schemaVersion": "cityverse.daily-native-observation/v1", "available": True,
            "observedAt": datetime.now(timezone.utc).isoformat(), "generation": 8,
            "source": "test-observer", "evidenceTrust": "lower-trust-native",
            "criticalOperationEligible": False, "strongBinding": False,
            "ues": [{"supi": "imsi-test-private"}],
            "slices": {name: {"registered": 1 if name == "embb" else 0, "pduEstablished": 0,
                              "n6Verified": False, "available": True}
                       for name in ("embb", "urllc", "mmtc", "v2x")}}


@pytest.mark.parametrize("case,status,code", [
    ("success", 200, None), ("model_failure", 502, "AI_GENERATION_FAILED"),
    ("unsupported_claim", 502, "AI_GENERATION_FAILED"),
    ("changed_generation", 503, "DAILY_NATIVE_OBSERVATION_UNAVAILABLE"),
    ("stale", 503, "DAILY_NATIVE_OBSERVATION_UNAVAILABLE"),
])
def test_trend_requires_fresh_stable_evidence_and_grounded_model(api, monkeypatch, case, status, code):
    calls = []

    def read():
        value = observation()
        if case == "stale": value["observedAt"] = "2000-01-01T00:00:00Z"
        if case == "changed_generation" and calls: value["generation"] = 9
        return value

    def generate(prompt, _instruction):
        calls.append(prompt)
        if case == "model_failure": raise OpenAIError("HTTP 401 test credential rejected")
        if case == "unsupported_claim": return "Traffic is active."
        return "One UE is registered. No UE traffic was observed."

    api.city.daily_observer = SimpleNamespace(read=read)
    model = SimpleNamespace(model="test-model", max_output_tokens=4096, reasoning_effort="low", generate_text=generate)
    monkeypatch.setattr(OpenAIClient, "from_env", classmethod(lambda cls: model))
    response = api.client.post("/api/onprem/daily-trend")
    assert response.status_code == status
    if code:
        assert response.json()["error"] == code
    else:
        assert response.json()["ai"]["status"] == "success"
        assert response.json()["generation"] == 8
        assert response.json()["criticalOperationEligible"] is False
    if calls:
        assert "imsi-test-private" not in calls[0]
    result = api.client.get("/api/onprem/daily-observation").json()
    assert result["ues"] == []
    assert "imsi-test-private" not in str(result)


class DailyKubernetesPort:
    """Zero-UE Kubernetes/OAM wire responses; production observer stays real."""
    slices = ('embb', 'urllc', 'mmtc', 'v2x')

    def __init__(self):
        self.revision = 'one'
        self.fault = None
        self.pod_reads = {}

    def inventory(self):
        values = [('amf', {'app.kubernetes.io/name': 'free5gc-amf', 'nf': 'amf'})]
        for role, label in [('gnb', 'ran'), ('upf', 'upf'), ('n6', 'upf')]:
            values += [(f'{role}-{s}', {'app.kubernetes.io/name': f'{role}-{s}',
                       'cityverse.io/role': label, 'cityverse.io/runtime': 'kubeadm'}) for s in self.slices]
        rows = [{'metadata': {'name': f'{name}-{self.revision}', 'labels': labels}}
                for name, labels in values]
        if self.fault == 'ambiguous': rows.append(deepcopy(rows[1]))
        return {'items': rows}

    @staticmethod
    def assoc(local, remote, lport, rport, number):
        return f'1 2 0 0 3 0 {number} 0 0 0 0 {lport} {rport} {local} <-> {remote} ' + '0 ' * 11 + '\n'

    def runner(self, command, **_kwargs):
        args = command[command.index('--context') + 2:]
        result = self.response(args)
        return SimpleNamespace(returncode=0, stdout=json.dumps(result) if not isinstance(result, str) else result)

    def response(self, args):
        stamp = datetime.now(timezone.utc).isoformat()
        if args[:2] == ['get', 'pods']: return self.inventory()
        if args[:2] == ['get', 'pod']:
            name = args[2]
            assert name.endswith('-' + self.revision), 'Old Pod name used after rollout'
            container = name.rsplit('-', 1)[0]
            self.pod_reads[name] = self.pod_reads.get(name, 0) + 1
            changed = self.fault == 'midread' and container == 'gnb-urllc' and self.pod_reads[name] % 2 == 0
            return {'metadata': {'name': name, 'namespace': 'lab', 'uid': name + ('-new' if changed else '-uid')},
                    'status': {'phase': 'Running', 'containerStatuses': [{'name': container, 'ready': True,
                        'containerID': 'containerd://' + name, 'imageID': 'image@sha256:' + 'a' * 64,
                        'restartCount': 0, 'state': {'running': {'startedAt': '2026-01-01T00:00:00Z'}}}]}}
        if args[0] == 'exec': return '2: n6    inet 10.200.1.2/24 scope global n6\n'
        path = args[-1]
        if 'registered-ue-context' in path: return []
        if 'upf-state' in path:
            sl = next(s for s in self.slices if f'upf-{s}-evidence' in path)
            return {'schemaVersion': 'cityverse.upf/v1', 'source': 'gtp5g-netlink', 'available': True,
                    'upf': 'upf-' + sl, 'errors': [], 'residuals': [], 'sessions': [], 'epoch': 'epoch',
                    'moduleVersion': '0.10.1', 'netns': 'net:[1]', 'observedAt': stamp,
                    'qosObservation': {'available': True, 'enabled': True, 'source': '/proc/gtp5g/qos',
                        'scope': 'kernel-module', 'errors': [], 'epoch': 'epoch', 'observedAt': stamp}}
        header = 'ASSOC SOCK STY SST ST HBKT ASSOC-ID TX_QUEUE RX_QUEUE UID INODE LPORT RPORT LADDRS <-> RADDRS HBINT INS OUTS MAXRT T1X T2X RTXC wmema wmemq sndbuf rcvbuf\n'
        if '/pods/amf-' in path:
            return {'schemaVersion': 'cityverse.ran-evidence/v1', 'role': 'amf', 'observedAt': stamp,
                    'sctp': header + ''.join(self.assoc('172.22.2.10', f'172.22.2.{i+31}', 38412, 40000+i, i) for i in range(4))}
        sl = next(s for s in self.slices if f'gnb-{s}-' in path)
        i = self.slices.index(sl)
        return {'schemaVersion': 'cityverse.ran-evidence/v1', 'role': 'gnb', 'observedAt': stamp,
                'config': {'gnbName': 'cv-fru-' + sl, 'ranN2Ip': f'172.22.2.{i+31}',
                           'amfN2Ip': '172.22.2.10', 'amfN2Port': 38412},
                'info': {'gnbInfo': {'gnbName': 'cv-fru-' + sl, 'plmnId': '20893', 'ranUeList': []}},
                'sctp': header + self.assoc(f'172.22.2.{i+31}', '172.22.2.10', 40000+i, 38412, i)}


@pytest.mark.parametrize('fault', [None, 'ambiguous', 'midread'])
def test_daily_observation_resolves_current_pods_and_rejects_incoherence(api, fault):
    from backend.onprem.application.providers import configured_daily_native_observer
    port = DailyKubernetesPort()
    driver = SimpleNamespace(backend='free-ran-ue', context='test', namespace='lab', runner=port.runner)
    native = lambda: {'runtime': 'kubeadm', 'generation': 8, 'errors': [], 'perUe': [],
                      'observedAt': datetime.now(timezone.utc).isoformat()}
    context = SimpleNamespace(ue_controller=SimpleNamespace(driver=driver, status=native))
    api.city.daily_observer = configured_daily_native_observer(context)
    api.city.daily_observation_ttl = 0
    api.city._monotonic = count().__next__
    first = api.client.get('/api/onprem/daily-observation')
    assert first.status_code == 200 and first.json()['available'] is True
    port.revision = 'two'
    port.fault = fault
    response = api.client.get('/api/onprem/daily-observation')
    assert response.status_code == 200
    assert response.json()['available'] is (fault is None), (response.json(), port.pod_reads)
    if fault:
        assert response.json()['reason'] == 'native_evidence_unavailable'
        assert response.json()['diagnostic']['phase'] == ('pod_inventory' if fault == 'ambiguous' else 'pod_identity_final')
    else:
        assert response.json()['generation'] == 8 and response.json()['ueCount'] == 0
        assert 'gnb-urllc-two' in port.pod_reads
    assert response.json()['criticalOperationEligible'] is False
