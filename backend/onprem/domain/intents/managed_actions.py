"""Identify managed actions and describe their supported policy and execution contracts."""

# free5GC SBI NFs that keep no per-UE state in the Pod and run behind one
# Kubernetes Service (state lives in MongoDB/UDR or is request scoped).
SCALABLE_NF_TYPES = frozenset({'NRF', 'UDM', 'UDR', 'NSSF'})
# N2/SCTP association state (AMF), PFCP session state (SMF) and GTP-U/PFCP
# forwarding state (UPF) are bound to one Pod. Replicas break them. AUSF holds
# the two-step 5G AKA exchange in process memory (a second replica may receive
# the confirmation and not know the challenge); PCF holds its UePool and
# AppSessionPool in process memory. Both are therefore refused as stateful.
STATEFUL_NF_TYPES = frozenset({'AMF', 'SMF', 'UPF', 'AUSF', 'PCF'})
STATEFUL_ALTERNATIVES = {'AMF': 'resize_nf', 'SMF': 'resize_nf', 'UPF': 'resize_nf or add_upf',
                         'AUSF': 'resize_nf', 'PCF': 'resize_nf'}


# Stable rejection codes (ContractError/ActuationBlocked messages).
SCALE_STATEFUL_REJECTED = 'scenario.ai_scale_nf_stateful_nf_rejected'
SCALE_NF_TYPE_UNSUPPORTED = 'scenario.ai_scale_nf_nf_type_unsupported'


def scale_rejection(nf_type):
    """Return the explicit refusal for scaling this NF type, or None."""
    value = str(nf_type or '').upper()
    if value in STATEFUL_NF_TYPES:
        return f'{SCALE_STATEFUL_REJECTED}:{value}:use_{STATEFUL_ALTERNATIVES[value].replace(" ", "_")}'
    if value not in SCALABLE_NF_TYPES:
        return f'{SCALE_NF_TYPE_UNSUPPORTED}:{value or "unknown"}'
    return None
