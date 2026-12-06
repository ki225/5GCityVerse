"""Identify managed actions and describe their supported policy and execution contracts."""


# Kinds with a managed scenario-AI executor (see domain/intents/managed_actions.py).


# Identity bound at prepare time rather than read from the frozen observation.


# Placement and UE handoff can affect every service on the city's shared RAN/core host.


# Every kind the managed scenario loop can carry end to end. Server policy
# (scenario_ai_iteration.allowedActions, budget.allowed_actions and one
# TargetPolicy per target) still has to name a kind before it is usable.

# Identity read at validation/prepare time instead of from the frozen
# observation. Only absolute desired-state actions use this; providers still
# compare-and-swap on the resourceVersion they read.

# No calibrated service-effect predictor exists for these kinds. Their
# effect is established only by the post-action verification window, so an
# 'unknown' prediction does not veto them (an 'infeasible' one still does).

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


# --- Closeout limits (accepted relaxation of the prediction gate) ----------
# One action per round may run on an 'unknown' effect prediction; the record
# carries an explicit marker so it is distinguishable from calibrated actions.
# Exception (P2b-1): an unknown that is ONLY rtt/loss measured-after (every
# calibrated rate prediction passed) does not count against this limit, so a
# multi-action plan can run; rtt/loss are judged on the measured echo probe and
# each action keeps its own receipt and rollback. A single update_qos plan keeps
# the qos-trial basis; multi-action plans use predictedServiceFeasibility.

# Single switch (top-level boolean in CITYVERSE_INTENT_CONFIG_FILE, default
# false): expose add_upf/assign_sessions to the model. The minimal system has
# no UPF controller and no second node, so they stay hidden by default.


# Post-verification outcomes recorded with the verification event.
