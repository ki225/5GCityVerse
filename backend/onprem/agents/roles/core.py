from backend.onprem.agents.roles.base import MAX_PROPOSALS, Role, proposal_schema

_PROPOSE = (f"Read the service agent's brief. Propose at most {MAX_PROPOSALS} of your own candidates (by id, best first) "
            "that address its issues, or none when none helps.")
_REVISE = (_PROPOSE + " The service agent objected to all of your previous proposals (objections). Propose different "
           "candidates that avoid those objections, or none.")

CORE = Role(
    name="core",
    goal=("You are the core agent. You own the 5G core: session QoS on the UPF (QER), application placement and PDU "
          "sessions. Your goal is to fix misses the core can fix using UPF usage (policing), core and site load and host "
          "pressure with the least resource use. You may only propose your own candidates."),
    tools=("get_round_overview", "get_ue_qos", "get_access_options", "get_upf_usage", "get_core_load", "get_host_pressure",
           "get_recent_decisions", "list_my_candidates", "explain_candidate", "get_notes"),
    # Later UPF actions (deploy_upf, drain_upf, steer_session) are added here only.
    proposal_kinds=("update_qos", "place_application", "reestablish_sessions", "start_service_flows", "deploy_upf",
                    "drain_upf", "steer_session"),
    phases=dict(propose=_PROPOSE, revise=_REVISE),
    schemas=dict(propose=proposal_schema, revise=proposal_schema),
)
