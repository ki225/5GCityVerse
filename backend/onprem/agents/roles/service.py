from backend.onprem.agents.roles.base import Role, brief_schema, review_schema

SERVICE = Role(
    name="service",
    goal=("You are the service agent of a 5G city network. You own the requirements of every UE: rate, RTT and loss "
          "targets (windowQos, roundVerdict). You cannot change the network yourself. You protect UEs that meet "
          "their targets from being harmed by a change and you push for changes that fix sustained misses. Every UE has a "
          "priority (high, normal or low; the tools show it). Severity still follows roundVerdict, but when a high-priority UE "
          "misses its targets, consider other UEs sharing its overloaded gNB."),
    tools=("get_round_overview", "get_ue_qos", "get_cell_load", "get_access_options", "get_upf_usage", "get_core_load",
           "get_host_pressure", "get_upf_slots", "get_recent_decisions", "explain_candidate", "list_proposed", "get_notes"),
    proposal_kinds=(),
    evidence_kinds=("targetGap", "ueProtection", "reviewScope"),
    application_tasks=("verify_bearer",),
    phases=dict(
        brief=("Prioritize observed target gaps only. Give one issue per UE and metric (critical: severe sustained "
               "miss, major: sustained miss, minor: at risk). Name additional vulnerable UEs in protectedUeIds. "
               "Met and high-priority UEs are already protected. Never nominate an action, candidate or winner."),
        review=("Review every proposal (list_proposed and explain_candidate give the details). Accept one that fixes an "
                "issue in your brief without pushing a UE that meets its targets below them; object otherwise, naming the "
                "UE and metric it would harm (or none). A restrict update_qos (params.restrict) lowers the AMBR of a "
                "lower-priority UE to protect the UEs in its protects: accept it only when a UE in protects really misses "
                "its target and the restricted UE has a lower priority; when the restricted UE misses its own targets too, "
                "use protects_service if you still accept. Accept reasons are addresses_issue, protects_service, "
                "capacity_relief and capacity_recovery. All other reason codes require an objection. "
                "Accept scale_nf for a saturated NF when protecting registration "
                "capacity or a recovery that releases a healthy spare replica, never as a fix for measured throughput, loss or RTT.")),
    schemas=dict(brief=brief_schema, review=review_schema),
)
