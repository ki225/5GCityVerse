"""City demand discussion data contracts. Model content never owns the round envelope.

No Kubernetes, model SDK, executable plan parser or persistence dependencies.
Fingerprints identify content; they are not credentials or execution permission.
"""
from dataclasses import asdict, dataclass
import math

from backend.onprem.core.errors import ContractError


def _text(value, name, *, empty=False, maximum=4096):
    if not isinstance(value, str) or (not empty and not value.strip()) or len(value) > maximum:
        raise ContractError("discussion_invalid_" + name)
    return value


# The discussion runs its model phases one after another (initial, challenge,
# response) with one repair slot, each limited to model_timeout_seconds. The
# wall budget must cover all of them plus a margin for checking and persistence.


@dataclass(frozen=True)
class DiscussionBudget:
    profile_version: str = "city-discussion-budget/v3"
    wall_seconds: float = 150
    model_timeout_seconds: float = 30
    max_rounds: int = 3
    max_calls: int = 18
    max_candidates: int = 8
    max_messages: int = 36
    max_reply_bytes: int = 65_536
    max_context_bytes: int = 2_097_152
    max_total_tokens: int = 262_144
    # Counts reasoning plus the reply. 2,048 truncated a capacity role (and left
    # a QoS role at 1,945) on the real city; 4,096 keeps 3 x 3 phases far below max_total_tokens.
    max_output_tokens: int = 4_096
    max_tool_reads: int = 18
    max_actions: int = 8

    def __post_init__(self):
        _text(self.profile_version, "budget_profile_version", maximum=128)
        for name in ("wall_seconds", "model_timeout_seconds"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or not 0 < value <= 3600:
                raise ContractError("discussion_invalid_" + name)
        for name in self.__dataclass_fields__:
            if name in {"profile_version", "wall_seconds", "model_timeout_seconds"}:
                continue
            value = getattr(self, name)
            minimum = 0 if name == "max_tool_reads" else 1
            if type(value) is not int or not minimum <= value <= 16_777_216:
                raise ContractError("discussion_invalid_" + name)
        if self.max_rounds > 3 or self.max_calls > 256 or self.max_candidates > 64 or self.max_actions > 64:
            raise ContractError("discussion_budget_outside_engine_bounds")
        if self.model_timeout_seconds > self.wall_seconds or self.max_output_tokens > self.max_total_tokens:
            raise ContractError("discussion_inconsistent_budget")
        if self.max_tool_reads > 18:
            raise ContractError("discussion_tool_reads_outside_engine_bounds")

    def to_dict(self):
        return {_camel(key): value for key, value in asdict(self).items()}

    @classmethod
    def from_dict(cls, raw):
        if type(raw) is not dict:
            raise ContractError("discussion_invalid_budget")
        aliases = {_camel(key): key for key in cls.__dataclass_fields__}
        if not set(raw) <= set(aliases):
            raise ContractError("discussion_unknown_budget_fields")
        return cls(**{aliases[key]: value for key, value in raw.items()})


def _camel(name):
    first, *rest = name.split("_")
    return first + "".join(word.title() for word in rest)
