"""Identify managed actions and describe their supported policy and execution contracts."""
from backend.onprem.core.errors import ContractError


QOS_VERSION_UNAVAILABLE = 'unavailable:native-qer-inventory'


# Kinds with a managed scenario-AI executor (see domain/intents/managed_actions.py).
MANAGED_ACTION_KINDS = frozenset({'update_qos', 'resize_nf', 'scale_nf', 'add_upf', 'assign_sessions', 'reattach_ue', 'deploy_gnb'})


# Native identity bound at prepare time rather than read from the frozen observation.
LATE_BOUND_VERSION = 'native-preflight'


# Placement and UE handoff can affect every service on the city's shared RAN/core host.
TOPOLOGY_ACTION_KINDS = frozenset({'deploy_gnb', 'reattach_ue', 'add_upf', 'assign_sessions'})


def _managed_kinds():
    return MANAGED_ACTION_KINDS


def action_operation_key(namespace, action_id):
    """Join an action to the namespace selected by its operation owner."""
    return namespace + ':' + action_id


def action_version_key(action, target):
    return 'update_qos:'+target if action=='update_qos' else target


def action_target_version(snapshot, action, target):
    versions=dict(snapshot.target_versions)
    key=action_version_key(action,target)
    if key in versions:
        value=versions[key]
        if not isinstance(value,str) or not value or action=='update_qos' and value==QOS_VERSION_UNAVAILABLE:
            raise ContractError('native_action_version_missing')
        return value
    if action=='update_qos':
        tokens={s.key.token for s in snapshot.sessions}
        if any(k.startswith('update_qos:') for k in versions) or tokens.intersection(versions):
            raise ContractError('native_qos_target_version_missing')
    value=versions.get(target)
    if not isinstance(value,str) or not value:
        raise ContractError('native_action_version_missing')
    return value

# Every kind the managed scenario loop can carry end to end. Server policy
# (scenario_ai_iteration.allowedActions, budget.allowed_actions and one
# TargetPolicy per target) still has to name a kind before it is usable.

# Native identity read at validation/prepare time instead of from the frozen
# observation. Only absolute desired-state actions use this; providers still
# compare-and-swap on the native resourceVersion they read.
LATE_BOUND_KINDS = frozenset({'scale_nf', 'add_upf', 'assign_sessions', 'reattach_ue', 'deploy_gnb'})

# No calibrated service-effect predictor exists for these kinds. Their
# effect is established only by the post-action verification window, so an
# 'unknown' prediction does not veto them (an 'infeasible' one still does).
POST_VERIFIED_KINDS = frozenset({'scale_nf', 'add_upf', 'assign_sessions', 'reattach_ue', 'deploy_gnb'})

# free5GC SBI NFs that keep no per-UE state in the Pod and run behind one
# Kubernetes Service (state lives in MongoDB/UDR or is request scoped).
SCALABLE_NF_TYPES = frozenset({'NRF', 'AUSF', 'UDM', 'UDR', 'PCF', 'NSSF'})
# N2/SCTP association state (AMF), PFCP session state (SMF) and GTP-U/PFCP
# forwarding state (UPF) are bound to one Pod. Replicas break them.
STATEFUL_NF_TYPES = frozenset({'AMF', 'SMF', 'UPF'})
STATEFUL_ALTERNATIVES = {'AMF': 'resize_nf', 'SMF': 'resize_nf', 'UPF': 'resize_nf or add_upf'}

DEFAULT_MIN_REPLICAS = 1
DEFAULT_MAX_REPLICAS = 3

# Stable rejection codes (ContractError/ActuationBlocked messages).
SCALE_STATEFUL_REJECTED = 'scenario.ai_scale_nf_stateful_nf_rejected'
SCALE_NF_TYPE_UNSUPPORTED = 'scenario.ai_scale_nf_nf_type_unsupported'
SCALE_TARGET_NOT_COMMISSIONED = 'scenario.ai_scale_nf_target_not_commissioned'
SCALE_REPLICAS_OUT_OF_RANGE = 'scenario.ai_scale_nf_replicas_out_of_range'
SCALE_REPLICAS_UNCHANGED = 'scenario.ai_scale_nf_replicas_unchanged'
SCALE_CAPACITY_INSUFFICIENT = 'scenario.ai_scale_nf_cluster_capacity_insufficient'
SCALE_READY_TIMEOUT = 'scenario.ai_scale_nf_ready_timeout'
SCALE_IDENTITY_CHANGED = 'scenario.ai_scale_nf_native_identity_changed'
SCALE_NOT_CONFIGURED = 'scenario.ai_scale_nf_not_configured'
RESIZE_BELOW_FLOOR = 'scenario.ai_resize_below_commissioned_floor'
RESIZE_FLOOR_UNAVAILABLE = 'scenario.ai_resize_floor_not_commissioned'
RESIZE_NONPOSITIVE = 'scenario.ai_resize_nonpositive_quantity'
UPF_NOT_CONFIGURED = 'scenario.ai_upf_controller_not_configured'
UPF_MIGRATION_UNSUPPORTED = 'scenario.ai_session_migration_not_commissioned'
UPF_DEPENDENCY_NOT_READY = 'scenario.ai_assign_sessions_dependency_not_ready'
GNB_NOT_CONFIGURED = 'scenario.ai_deploy_gnb_not_configured'
REATTACH_NOT_CONFIGURED = 'scenario.ai_reattach_ue_not_configured'
REATTACH_DISPATCH_CHANGED = 'scenario.ai_reattach_ue_dispatch_changed'

NOT_CONFIGURED_CODES = {'scale_nf': SCALE_NOT_CONFIGURED, 'add_upf': UPF_NOT_CONFIGURED,
                        'assign_sessions': UPF_NOT_CONFIGURED, 'reattach_ue': REATTACH_NOT_CONFIGURED, 'deploy_gnb': GNB_NOT_CONFIGURED}


def scale_rejection(nf_type):
    """Return the explicit refusal for scaling this NF type, or None."""
    value = str(nf_type or '').upper()
    if value in STATEFUL_NF_TYPES:
        return f'{SCALE_STATEFUL_REJECTED}:{value}:use_{STATEFUL_ALTERNATIVES[value].replace(" ", "_")}'
    if value not in SCALABLE_NF_TYPES:
        return f'{SCALE_NF_TYPE_UNSUPPORTED}:{value or "unknown"}'
    return None


ACTION_GUIDE = {
    'update_qos': ('Raise or lower the session AMBR/QER of owned PDU sessions through the SMF. '
                   'Use when the receiver is policy-limited (QER cap below offered load). One action may list '
                   'several sessions and a plan may hold several update_qos actions; together they must cover '
                   'every member session, and a session may appear in only one action of a plan.'),
    'resize_nf': ('Change CPU/memory requests and limits of one running NF Pod in place (no restart). '
                  'Use when an NF is CPU/memory limited. Growing and shrinking are both allowed; shrinking '
                  'never goes below the commissioned manifest requests or the current memory working set.'),
    'scale_nf': ('Set the replica count of one stateless SBI NF Deployment (NRF/AUSF/UDM/UDR/PCF/NSSF) '
                 'behind its Service. Use when control-plane request load, not user-plane throughput, is the '
                 'bottleneck. Replicas stay within the commissioned min..max (default 1..3); success requires '
                 'readyReplicas to reach the target before the action timeout. AMF (N2/SCTP), SMF (PFCP) and '
                 'UPF (GTP-U/PFCP) are refused: use resize_nf for AMF/SMF and resize_nf or add_upf for UPF.'),
    'add_upf': ('Choose a commissioned UPF target whose fixed facility_id matches the desired city site. '
                'The target pins the template and backing node. The SMF must confirm selection. '
                'Use when the serving UPF is the bottleneck and in-place resize is insufficient. Requires the '
                'native UPF controller and verified placement capacity. Placement alone does not move active sessions.'),
    'assign_sessions': ('Use the selected UPF target and its fixed mode. For reestablish, supply exactly one '
                        'current demand session in session_keys. The runtime stops its traffic, releases the old '
                        'PDU, installs native selection on that UPF, then verifies a new PDU and measures traffic. '
                        'For a same-plan add_upf, depend on that action and use expected_version "dependency:<id>". '
                        'Use migrate only when the target grants in-place migration.'),
    'deploy_gnb': ('Deploy a gNB at the exact authorized undeployed facility. Its target_id and facility_id must match. '
                   'Order reattach_ue to that facility after this action has reported Ready.'),
    'reattach_ue': ('Re-attach one UE (supi) to another gNB (target_gnb_id). Use when the UE is served by an '
                    'overloaded or distant gNB. Available only when the UE runtime commissions the re-attach port.'),
}


def guide_text(kinds):
    """Model-facing description of the authorized kinds only."""
    rows = [f'{kind}: {ACTION_GUIDE[kind]}' for kind in sorted(set(kinds)) if kind in ACTION_GUIDE]
    if not rows:
        return ''
    return (' Authorized action kinds, their purpose and limits (the system re-checks every limit): '
            + ' | '.join(rows)
            + ' | Scheduling: the system runs actions that touch disjoint sessions/resources concurrently and '
              'orders dependent or conflicting ones (assign_sessions after its add_upf, update_qos after a '
              'same-plan capacity change); a failed action stops later batches and each action keeps its receipt.'
            + f' | Late-bound native identity: when the schema fixes expected_version to "{LATE_BOUND_VERSION}", '
              'copy it exactly; the executor reads and compares the current native version.')


# --- Closeout limits (accepted relaxation of the prediction gate) ----------
# One action per round may run on an 'unknown' effect prediction; the record
# carries an explicit marker so it is distinguishable from calibrated actions.
# Exception (P2b-1): an unknown that is ONLY rtt/loss measured-after (every
# calibrated rate prediction passed) does not count against this limit, so a
# multi-action plan can run; rtt/loss are judged on the measured echo probe and
# each action keeps its own receipt and rollback. A single update_qos plan keeps
# the qos-trial basis; multi-action plans use predictedServiceFeasibility.
MAX_UNKNOWN_PREDICTION_ACTIONS = 1
UNKNOWN_PREDICTION_LIMIT = 'scenario.ai_unknown_prediction_action_limit'
ALLOWED_WITH_UNKNOWN_PREDICTION = 'scenario.ai_allowed_with_unknown_prediction'

# Single switch (top-level boolean in CITYVERSE_INTENT_CONFIG_FILE, default
# false): expose add_upf/assign_sessions to the model. The minimal system has
# no UPF controller and no second node, so they stay hidden by default.
UPF_ACTIONS_SWITCH = 'managed_upf_actions_enabled'
UPF_GATED_KINDS = frozenset({'add_upf', 'assign_sessions'})


def model_selectable(kinds, *, upf_enabled=False, reattach_available=False, deploy_gnb_available=False):
    """Kinds the model may see and pick; never one guaranteed to be not_configured."""
    result = set(kinds) & MANAGED_ACTION_KINDS
    if upf_enabled is not True:
        result -= UPF_GATED_KINDS
    if deploy_gnb_available is not True:
        result.discard('deploy_gnb')
    if reattach_available is not True:
        result.discard('reattach_ue')
    return sorted(result)


# Post-verification outcomes recorded with the verification event.
OUTCOME_EFFECTIVE = 'effective'
OUTCOME_IMPROVED_NOT_MET = 'improved_not_met_kept'
OUTCOME_UNMEASURED = 'unmeasured_kept'
OUTCOME_REVERTED = 'ineffective_reverted'
OUTCOME_ROLLBACK_FAILED = 'ineffective_rollback_failed'
