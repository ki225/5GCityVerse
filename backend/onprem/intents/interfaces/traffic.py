"""Application-owned contracts for trusted scenario traffic and attachment ports."""
from __future__ import annotations

from collections.abc import Mapping
from typing import Any, AsyncContextManager, Protocol

from backend.onprem.domain.scenarios.readiness import ServiceIntentTrafficLease


class ScenarioTrafficPort(Protocol):
    async def start(self, body: Mapping[str, Any], *, intent: Any,
                    operation_id: str, owner: str, reservation: Any = None) -> dict: ...

    async def readback(self, intent: Any, owner: str, operation_id: str,
                       request_id: str) -> dict | None: ...

    async def release(self, intent: Any, owner: str, release_operation_id: str) -> dict: ...

    async def drain(self, intent: Any, owner: str, release_operation_id: str) -> dict: ...


class ScenarioAttachmentPort(Protocol):
    transition_adapter: Any

    def attachment_guard(self, binding: dict, owner: str) -> AsyncContextManager: ...

    async def read_attachment(self, binding: dict, owner: str) -> dict: ...

    async def assert_hold_binding(self, binding: dict, owner: str, intent_id: str) -> None: ...

    def released_snapshot(self, round_id: str) -> dict: ...

    def released_snapshot_matches(self, snapshot: dict) -> bool: ...

    async def record_formal_started(self, binding: dict, owner: str, operation_id: str, *,
                                    baseline_ref: str, operation_reader: Any) -> Any: ...

    async def record_formal_outcome(self, binding: dict, owner: str, operation_id: str, *,
                                    outcome: str, baseline_ref: str,
                                    operation_reader: Any) -> Any: ...


class PopulationAuthorityPort(Protocol):
    def __call__(self, lease: ServiceIntentTrafficLease, operation_id: str) -> ServiceIntentTrafficLease: ...
