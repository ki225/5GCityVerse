"""Gate optional tests that inspect the ignored local maintenance runner."""

from pathlib import Path
import ast

import pytest


def require_current_runner(name: str = "two_ue_baseline_arm117.py") -> Path:
    runner = Path(__file__).resolve().parents[3] / ".cache/kubeadm-lab" / name
    if not runner.is_file():
        pytest.skip("local maintenance runner is absent from this checkout")
    source = runner.read_text(encoding="utf-8")
    if has_legacy_imports(source):
        pytest.skip("local maintenance runner still imports pre-migration backend modules")
    return runner


def has_legacy_imports(source: str) -> bool:
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and (node.module or "").startswith("backend.onprem_"):
            return True
        if isinstance(node, ast.Import) and any(
            alias.name.startswith("backend.onprem_") for alias in node.names
        ):
            return True
    return False
