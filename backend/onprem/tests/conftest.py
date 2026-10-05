"""Unit tests must not alter or depend on live admission/round journals."""
import os
from pathlib import Path
import tempfile
import pytest


# Set paths before collection imports onprem_server and constructs its stores.
# This affects only the pytest process, never the separately running helper.
_state_root = Path(tempfile.mkdtemp(prefix="cityverse-pytest-state-"))
os.environ["CITYVERSE_ONPREM_ROUND_STATE_FILE"] = str(_state_root / "rounds.sqlite3")
os.environ["CITYVERSE_ONPREM_UE_STATE_FILE"] = str(_state_root / "ue.sqlite3")


@pytest.fixture(autouse=True)
def isolated_application_policy_registry(tmp_path, monkeypatch):
    from backend.onprem.api import server as onprem_server
    from backend.onprem.scenarios.rounds import RoundLedger
    monkeypatch.setattr(onprem_server, "policy_quarantine_registry", tmp_path / "policy-quarantine.json")
    monkeypatch.setattr(onprem_server, "round_ledger", RoundLedger(tmp_path / "rounds.sqlite3"))
    monkeypatch.setattr(onprem_server, "round_coordinator", None)
