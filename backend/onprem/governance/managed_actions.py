SCALABLE_NF_TYPES = frozenset({'NRF', 'AUSF', 'UDM', 'UDR', 'PCF', 'NSSF'})
# N2/SCTP association state (AMF), PFCP session state (SMF) and GTP-U/PFCP
# forwarding state (UPF) are bound to one Pod. Replicas break them.
STATEFUL_NF_TYPES = frozenset({'AMF', 'SMF', 'UPF'})
STATEFUL_ALTERNATIVES = {'AMF': 'resize_nf', 'SMF': 'resize_nf', 'UPF': 'resize_nf or add_upf'}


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
