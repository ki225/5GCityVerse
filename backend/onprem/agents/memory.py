"""Validated aggregate memory for adaptive policy decisions."""
from __future__ import annotations

from pathlib import Path
import math
import sqlite3

from backend.onprem.agents.contracts import ScenarioContract, _digest


class ValidatedMemory:
    """Local episodic memory; stores aggregate outcomes, never UE identities."""

    def __init__(self, path: Path):
        if not path.is_absolute() or path.is_symlink():
            raise ValueError("Memory requires an absolute non-symlink path")
        self.path = path
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE IF NOT EXISTS adaptive_lessons ("
                       "scenario_id TEXT NOT NULL, contract_digest TEXT NOT NULL, "
                       "iteration INTEGER NOT NULL, observation_digest TEXT NOT NULL, "
                       "candidate_id TEXT, outcome TEXT NOT NULL, improvement REAL, response_id TEXT NOT NULL, "
                       "recorded_at REAL NOT NULL, PRIMARY KEY (scenario_id, iteration))")

    def record(self, contract: ScenarioContract, iteration: int, observation: dict,
               candidate_id: str | None, outcome: str, improvement: float | None,
               response_id: str,
               *, now: float) -> None:
        if (type(iteration) is not int or iteration < 0
                or outcome not in {"no_op", "no_holdout", "effect_verified", "no_effect", "regressed", "action_failed"}
                or not isinstance(response_id, str) or not response_id
                or (improvement is not None and (type(improvement) not in (int, float)
                    or not math.isfinite(improvement)))):
            raise ValueError("Only validated bounded outcomes enter memory")
        # Raw SUPIs and packet records must not enter the planner's memory.
        identity = {key: observation[key] for key in ("roundId", "generation", "sequence", "observedAt")}
        with sqlite3.connect(self.path) as db:
            db.execute("INSERT INTO adaptive_lessons VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                       (contract.scenario_id, contract.digest, iteration, _digest(identity),
                        candidate_id, outcome, improvement, response_id, now))

    def recent(self, contract: ScenarioContract, *, limit: int = 5) -> list[dict]:
        if type(limit) is not int or not 1 <= limit <= 20:
            raise ValueError("Invalid memory read limit")
        with sqlite3.connect(self.path) as db:
            rows = db.execute("SELECT iteration, candidate_id, outcome, improvement FROM adaptive_lessons "
                              "WHERE scenario_id=? AND contract_digest=? ORDER BY iteration DESC LIMIT ?",
                              (contract.scenario_id, contract.digest, limit)).fetchall()
        return [{"iteration": row[0], "candidateId": row[1], "outcome": row[2],
                 "improvementPercent": row[3]} for row in rows]
