"""Immutable domain-agent definitions; no operation-stage or execution roles."""
from dataclasses import dataclass


ROLE_CONTRACT_VERSION = 'cityverse.domain-agents/v2'


@dataclass(frozen=True)
class DomainAgent:
    name: str
    key: str
    role: str
    goal: str
    backstory: str
    tools: tuple
    allow_delegation: bool = False

    def to_dict(self):
        return dict(name=self.name, key=self.key, role=self.role, goal=self.goal,
            backstory=self.backstory, tools=[tool.definition() for tool in self.tools],
            allow_delegation=self.allow_delegation, contractVersion=ROLE_CONTRACT_VERSION)

    def instruction(self):
        return (f'Agent: {self.name}. Role: {self.role}. Goal: {self.goal}. '
                f'Backstory: {self.backstory}. '
                'Delegation is disabled: no delegation tool, peer spawning or authority transfer. '
                'Cross-domain consultation happens only through the coordinator phase barriers. ')
