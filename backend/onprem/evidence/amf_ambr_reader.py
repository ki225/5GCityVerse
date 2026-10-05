"""Read-only exact-Pod AMF transport primitive; not wired to capabilities.

kubectl(argv, timeout=seconds) is a trusted startup-injected bounded transport.
ExpectedUe must come from a prior separately fenced trusted binding observation
with external owned UE/PDU and gNB checks, never this reader's response. Both
observations may use the same AMF authority; this is not independent NGAP
provenance or enforcement proof. No Service URL is accepted.
"""
from datetime import datetime, timezone
import json
import re
import time

from backend.onprem.policy.amf_ambr import AmfIncarnation, BoundAmfRead, ExpectedUe, parse_ue_ambr


class PodBoundAmfReader:
    def __init__(self, kubectl, namespace, pod_name, *, clock=time.time, monotonic=time.monotonic):
        if not callable(kubectl) or any(not isinstance(v, str) or not re.fullmatch(r'[a-z0-9][a-z0-9.-]{0,252}', v)
                                        for v in (namespace, pod_name)):
            raise ValueError('Trusted kubectl and exact namespace/Pod name required')
        self.kubectl, self.namespace, self.pod_name = kubectl, namespace, pod_name
        self.clock, self.monotonic = clock, monotonic

    def read(self, expected):
        unavailable = lambda: {'available': False, 'source': 'amf-active-ue-context',
                               'reason': 'pod_bound_read_unavailable', 'enforcementVerified': False}
        if not isinstance(expected, ExpectedUe):
            return unavailable()
        deadline = self.monotonic() + 10
        def stamp():
            return datetime.fromtimestamp(self.clock(), timezone.utc).isoformat()
        def get(args):
            remaining = deadline-self.monotonic()
            if remaining <= 0:
                raise ValueError('expired')
            raw = self.kubectl(args, timeout=min(5, remaining))
            if self.monotonic() >= deadline or not isinstance(raw, str) or len(raw.encode('utf-8')) > 8*1024*1024:
                raise ValueError('unbounded or expired response')
            return json.loads(raw)
        def pod_identity():
            pod = get(['get', 'pod', self.pod_name, '-n', self.namespace, '-o', 'json'])
            meta, status = pod['metadata'], pod['status']
            if (meta['name'] != self.pod_name or meta['namespace'] != self.namespace
                    or meta.get('deletionTimestamp')
                    or meta.get('labels', {}).get('app.kubernetes.io/name') != 'free5gc-amf'
                    or meta.get('labels', {}).get('nf') != 'amf'
                    or status.get('phase') != 'Running'):
                raise ValueError('Pod mismatch')
            rows = [c for c in status['containerStatuses'] if c['name'] == 'amf']
            if len(rows) != 1 or rows[0].get('ready') is not True:
                raise ValueError('AMF not ready')
            c = rows[0]
            result = (meta['uid'], c['containerID'], c['imageID'], c['restartCount'], c['state']['running']['startedAt'])
            if (any(not isinstance(v, str) or not v for v in (result[0], result[1], result[2], result[4]))
                    or type(result[3]) is not int or result[3] < 0):
                raise ValueError('Incomplete incarnation')
            return result
        def observation():
            # API-server Pod proxy selects this named Pod, not an arbitrary
            # Service endpoint. UID/container fencing detects replacement.
            raw = get(['get', '--raw', '/api/v1/namespaces/'+self.namespace+'/pods/'+self.pod_name+
                       ':8080/proxy/namf-oam/v1/registered-ue-context'])
            if not isinstance(raw, list):
                raise ValueError('OAM inventory unavailable')
            rows = [row for row in raw if isinstance(row, dict) and row.get('Supi') == expected.supi]
            if len(rows) != 1 or not isinstance(rows[0].get('ueAmbrObservation'), dict):
                raise ValueError('Active UE unavailable or ambiguous')
            return rows[0]['ueAmbrObservation']
        try:
            before = pod_identity()
            started = stamp()
            payload = observation()
            received = stamp()
            middle = pod_identity()
            repeated = observation()
            after = pod_identity()
            if before != middle or before != after:
                return unavailable()
            nf_before, nf_after = payload.get('nfInstanceId'), repeated.get('nfInstanceId')
            if not isinstance(nf_before, str) or not nf_before or nf_after != nf_before:
                return unavailable()
            envelope = BoundAmfRead(AmfIncarnation(*before, nf_before), AmfIncarnation(*after, nf_after), started, received)
            result = parse_ue_ambr(payload, expected=expected, transport=envelope, now=self.clock())
            # Re-read identity must also remain an available same-UE source;
            # it cannot substitute a fresh timestamp for the original payload.
            repeated_envelope = BoundAmfRead(envelope.before, envelope.after, started, stamp())
            repeated_result = parse_ue_ambr(repeated, expected=expected, transport=repeated_envelope, now=self.clock())
            if (not repeated_result['available']
                    or result.get('ueAmbrMbps') != repeated_result.get('ueAmbrMbps')):
                return unavailable()
            return result
        except Exception:
            return unavailable()
