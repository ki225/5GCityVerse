"""Cross-module execution facts and dependency conditions."""
from dataclasses import asdict, dataclass
from enum import Enum
from typing import Callable
import math
import re

class ConditionState(str, Enum):
    SATISFIED = 'satisfied'
    PENDING = 'pending'
    REJECTED = 'rejected'
    UNCERTAIN = 'uncertain'

@dataclass(frozen=True)
class ResourceScope:
    round_id: str | None
    generation: int | None
    population_revision: int = 0

    def __post_init__(self):
        if self.round_id is not None and (type(self.round_id) is not str or not 1 <= len(self.round_id) <= 128):
            raise ValueError('Invalid execution round scope')
        if self.generation is not None and (type(self.generation) is not int or self.generation < 0):
            raise ValueError('Invalid execution generation scope')
        if type(self.population_revision) is not int or self.population_revision < 0:
            raise ValueError('Invalid execution population scope')

    @classmethod
    def from_snapshot(cls, value):
        return cls(value.get('roundId'), value.get('generation'), value.get('populationRevision', 0))

@dataclass(frozen=True)
class WaitCondition:
    reason: str
    scope: ResourceScope
    operation_id: str | None = None
    retry_after: float = 1.0
    state: ConditionState = ConditionState.PENDING

    def __post_init__(self):
        if type(self.reason) is not str or not re.fullmatch(r'[a-z][a-z0-9_.]{0,95}', self.reason):
            raise ValueError('Invalid execution dependency reason')
        if type(self.scope) is not ResourceScope or type(self.state) is not ConditionState:
            raise ValueError('Typed execution dependency required')
        if self.operation_id is not None and (type(self.operation_id) is not str or not 1 <= len(self.operation_id) <= 128):
            raise ValueError('Invalid dependency operation identity')
        if type(self.retry_after) not in (int, float) or not math.isfinite(self.retry_after) or not 0 < self.retry_after <= 300:
            raise ValueError('Invalid dependency retry interval')

    def record(self):
        value = asdict(self)
        value['state'] = self.state.value
        return value


@dataclass(frozen=True)
class ExecutionHooks:
    span: Callable
    admission_lock: Callable
    evaluation: Callable

    def __post_init__(self):
        if not all(callable(value) for value in (self.span, self.admission_lock, self.evaluation)):
            raise ValueError('Explicit execution hooks required')
