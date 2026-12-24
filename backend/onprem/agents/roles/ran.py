from backend.onprem.agents.roles.base import CROSS_REVIEW, MAX_PROPOSALS, Role, proposal_schema, review_schema

_PROPOSE = (f"Read the service agent's brief. Propose at most {MAX_PROPOSALS} of your own candidates (by id, best first) "
            "that address its issues, or none when none helps.")
_REVISE = (_PROPOSE + " The service agent objected to all of your previous proposals (objections). Propose different "
           "candidates that avoid those objections, or none.")

RAN = Role(
    name="ran",
    goal=("You are the RAN agent. You own the radio side: which gNB serves each UE and whether a new gNB is deployed. "
          "Relieve saturated cells or address observed RTT misses with as few UE moves as possible. "
          "For latency, compare path RTT even at equal load. Weigh the interruption of re-registration. You may "
          "only propose your own candidates. Use the radio measurement, eligible access path and interruption facts "
          "bound to each candidate. Offered utilization and modeled RTT are not measurements. Omit unsupported moves."),
    tools=("get_round_overview", "get_ue_qos", "get_cell_load", "get_access_options", "get_host_pressure",
           "get_recent_decisions", "list_my_candidates", "explain_candidate", "get_notes"),
    proposal_kinds=("reattach_ue", "deploy_gnb"),
    evidence_kinds=("radio", "access", "interruption"),
    phases=dict(propose=_PROPOSE, revise=_REVISE, cross_review=CROSS_REVIEW),
    schemas=dict(propose=proposal_schema, revise=proposal_schema, cross_review=review_schema),
)
