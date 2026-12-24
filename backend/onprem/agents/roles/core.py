from backend.onprem.agents.roles.base import CROSS_REVIEW, MAX_PROPOSALS, Role, proposal_schema, review_schema

_PROPOSE = (f"Read the service agent's brief. Propose at most {MAX_PROPOSALS} of your own candidates (by id, best first) "
            "that address its issues, or none when none helps.")
_REVISE = (_PROPOSE + " The service agent objected to all of your previous proposals (objections). Propose different "
           "candidates that avoid those objections, or none.")

CORE = Role(
    name="core",
    goal=("You are the core agent. You own the 5G core: session QoS on the UPF (QER), application placement and PDU "
          "sessions. Your goal is to fix misses the core can fix using UPF usage (policing), core and site load and host "
          "pressure with the least resource use; a UPF slot (get_upf_slots) can be deployed at an edge or distributed site, "
          "a UE's PDU session steered to it (its applications move to the slot's site in the same action, so judge it by "
          "modelRttMsWithApp, the RTT with the application beside the UPF, never by modelRttMs alone) and the slot drained "
          "when unused (sessions and applications go back). When a UPF is over its capacity (upfOptions[].overloaded, "
          "get_upf_slots) a steer_session or deploy_upf with expected.purpose relief moves one lower-priority, small UE off "
          "it, and only when a UE sharing that UPF misses its target. update_qos comes in two kinds: a relaxing one (raise the session AMBR so "
          "the QER stops dropping offered traffic) and a restricting one (params.restrict: lower the AMBR of a lower-priority "
          "session to protect a higher-priority UE). Every UE has a priority (high, normal, low; the tools show it). A "
          "restrict candidate is listed only when a higher-priority UE (expected.protects) misses its target and shares an "
          "overloaded gNB with the restricted session, so compare expected.utilizationIfRestricted with what the restricted "
          "UE gives up. get_core_load shows controlPlane. scale_nf adds one Pod to a saturated stateless NF. "
          "A scale_nf recovery releases one extra replica from this round after sustained health. "
          "Check host pressure and site budget. Scaling out can reduce registration risk (controlPlaneRisk), never claim "
          "it fixes receiver QoS. Prefer scale-out only for a matching control-plane risk. Use each candidate's "
          "verified session path, UPF status and shared quota, or control-plane and site facts for NF changes. "
          "A serving UPF need not accept new sessions. Abstain when the required facts are missing."),
    tools=("get_round_overview", "get_ue_qos", "get_access_options", "get_upf_usage", "get_core_load", "get_upf_slots",
           "get_host_pressure", "get_recent_decisions", "list_my_candidates", "explain_candidate", "get_notes"),
    # UPF actions: deploy_upf starts a declared slot, steer_session moves one UE's PDU session, drain_upf takes a slot back.
    proposal_kinds=("scale_nf", "update_qos", "place_application", "reestablish_sessions", "start_service_flows", "deploy_upf",
                    "drain_upf", "steer_session"),
    phases=dict(propose=_PROPOSE, revise=_REVISE, cross_review=CROSS_REVIEW),
    evidence_kinds=("sessionPath", "upf", "quota", "controlPlane"),
    schemas=dict(propose=proposal_schema, revise=proposal_schema, cross_review=review_schema),
)
