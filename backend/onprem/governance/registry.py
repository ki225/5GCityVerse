from types import MappingProxyType
from typing import NamedTuple


class _Agent(NamedTuple):
    role: str
    domain: str
    capabilities: tuple
    scopes: tuple


def _executor(domain, *actions):
    return _Agent("executor", domain, actions, ("network:read", domain + ":execute"))


_AGENTS = MappingProxyType({
    "planner": _Agent("planner", "management", ("plan_actions",), ("network:read", "plan:propose")),
    "monitor": _Agent("observer", "observability", ("observe_network",), ("network:read",)),
    "qos": _executor("qos", "update_qos"),
    "ran": _executor("ran", "deploy_gnb", "reattach_ue"),
    "core": _executor("core", "reestablish_sessions"),
    "resource": _executor(
        "resource",
        "start_service_flows",
        "stop_service_flows",
        "place_application",
        "remove_application",
        "scale_nf",
    ),
})

_EXECUTORS = MappingProxyType({
    action: agent_id
    for agent_id, agent in _AGENTS.items()
    if agent.role == "executor"
    for action in agent.capabilities
})


class AgentRegistry:
    def __init__(self):
        self._disabled = set()
        self._revisions = dict.fromkeys(_AGENTS, 0)

    def revision(self, agent_id):
        return self._revisions[agent_id]

    def _public(self, agent_id):
        agent = _AGENTS[agent_id]
        return dict(
            id=agent_id,
            role=agent.role,
            domain=agent.domain,
            capabilities=list(agent.capabilities),
            scopes=list(agent.scopes),
            active=agent_id not in self._disabled,
        )

    def discover(self, capability=None, domain=None, *, include_disabled=False):
        return [
            self._public(agent_id)
            for agent_id, agent in _AGENTS.items()
            if (include_disabled or agent_id not in self._disabled)
            and (capability is None or capability in agent.capabilities)
            and (domain is None or domain == agent.domain)
        ]

    def resolve(self, agent_id):
        if agent_id not in _AGENTS:
            raise KeyError("Unknown agent")
        if agent_id in self._disabled:
            raise PermissionError("Agent is disabled")
        return self._public(agent_id)

    def set_active(self, agent_id, active):
        if agent_id not in _AGENTS:
            raise KeyError("Unknown agent")
        if type(active) is not bool:
            raise TypeError("active must be a bool")
        if active != (agent_id not in self._disabled):
            self._revisions[agent_id] += 1
        if active:
            self._disabled.discard(agent_id)
        else:
            self._disabled.add(agent_id)
        return self._public(agent_id)

    def executor_for(self, action):
        if action not in _EXECUTORS:
            raise KeyError("Unknown action")
        return self.resolve(_EXECUTORS[action])
