"""Checkpoint state contains references and bounded summaries, never UE rows."""
from typing import TypedDict


class AgentGraphState(TypedDict, total=False):
    thread_id: str
    contract_digest: str
    cycle: int
    before_ref: str
    before_seal_ref: str
    after_ref: str
    plan_ref: str
    validated_ref: str
    action_ref: str
    verification_ref: str
    outcome_ref: str
    active_ref: str
    phase: str
    route: str
    stop_reason: str
    error_code: str
    changes: int
    last_change: int
    baseline_ref: str

