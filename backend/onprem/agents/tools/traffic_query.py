"""Select a read-only handler from local registrations. No model, provider or network write is needed."""
import time

from backend.onprem.agents.roles import APPLICATION_ROLES
from backend.onprem.core import agent_gateway
from backend.onprem.domain.intents.knowledge import references
from backend.onprem.domain.intents.traffic_query import network_quality, road_answer


def dispatch(request, observed, snapshot, targets, demand):
    captured = time.time()
    registrations = {role.name: role.capabilities(captured) for role in APPLICATION_ROLES.values()}
    assignments = []

    def delegate(task, evidence, handler, *args):
        now = time.time()
        owner = next((name for name, role in registrations.items()
                      if task in role["applicationTasks"] and evidence in role["evidenceKinds"]
                      and not role["proposalKinds"] and role["expiresAt"] > now), None)
        with agent_gateway.call("agent", task, agent=owner, phase="application") as call:
            assignments.append(dict(task=task, agent=owner, evidenceKind=evidence, callId=call.id,
                                    expiresAt=registrations[owner]["expiresAt"] if owner else None))
            if owner is None:
                call.settle("denied", "not_authorized")
                return None
            return handler(*args)

    application = delegate("road_congestion", "roadObservation", road_answer,
                           {"observation": request.get("observation")}, observed, captured)
    network = delegate("verify_bearer", "targetGap", network_quality, snapshot, targets, request["demandId"], demand)
    return dict(assignments=assignments, references=references(links=True),
                application=application or dict(status="unavailable", answer="沒有可查詢路況的角色。"),
                network=network or dict(measurementState="undecided", reasonCodes=["no_authorized_role"]))
