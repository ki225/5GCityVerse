"""Prepared Kubernetes writes and the evidence of pre-dispatch rejection."""
from backend.onprem.core.errors import EvidenceConflict, EvidenceIntegrityFault, EvidenceUnavailable
from dataclasses import dataclass
from enum import Enum
import hashlib
import json



class KubeadmMutationKind(Enum):
    UE_SESSION_ACTIVATE = 'ue_session_activate'
    POD_APPLY = 'pod_apply'
    POD_CREATE = 'pod_create'
    POD_DELETE = 'pod_delete'
    NAS_DEREGISTER = 'nas_deregister'
    TERMINAL_PATCH = 'terminal_patch'
    TERMINAL_SIGNAL = 'terminal_signal'
    NETWORK_LATENCY = 'network_latency'
    GNB_CREATE = 'gnb_create'


@dataclass(frozen=True)
class KubeadmMutation:
    """Exact prepared dispatch. No timestamps, grants or ownership are invented."""
    kind: KubeadmMutationKind
    context: str
    namespace: str
    target_json: str
    argv: tuple[str, ...]
    input_text: str | None
    request_id: str

    @property
    def body_sha256(self):
        return hashlib.sha256((self.input_text or '').encode()).hexdigest()

    @property
    def request_sha256(self):
        return hashlib.sha256(json.dumps([self.kind.value, self.context, self.namespace,
            self.target_json, self.argv, self.input_text, self.request_id], separators=(',', ':'),
            allow_nan=False).encode()).hexdigest()


_NOT_SENT_PROOF = object()


class NativeDispatchNotSent(EvidenceUnavailable):
    """Only an exact rejection by the driver guard proves zero process entry."""
    def __init__(self, mutation, *, _proof=None, reason='Native dispatch rejected before process entry'):
        if _proof is not _NOT_SENT_PROOF or type(mutation) is not KubeadmMutation:
            raise ValueError('Trusted exact pre-entry proof required')
        self.mutation=mutation
        self.request_id=mutation.request_id
        self._proof=_proof
        super().__init__(reason)

    def matches(self, mutation):
        return (self._proof is _NOT_SENT_PROOF and type(mutation) is KubeadmMutation
                and self.mutation==mutation and self.request_id==mutation.request_id)


def not_sent_proof(error):
    """A terminal guard refusal can also carry an exact proof of non-entry."""
    if type(error) is NativeDispatchNotSent:
        proof = error
    elif isinstance(error, (EvidenceConflict, EvidenceIntegrityFault)):
        proof = error.__cause__
    else:
        return None
    if type(proof) is NativeDispatchNotSent and proof.matches(proof.mutation):
        return proof
    return None
