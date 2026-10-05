"""The retired UERANSIM renderer must not recreate old deployment settings."""

from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[3]


def test_legacy_cluster_config_cli_fails_closed(tmp_path):
    output = tmp_path / "retired-values"
    result = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "cloud" / "render-cluster-config.py"),
         "--platform", "onprem", "--output", str(output)],
        capture_output=True, text=True, check=False,
    )
    assert result.returncode != 0
    assert "retired" in result.stderr
    assert not output.exists()


def test_legacy_ueransim_config_assets_are_absent():
    assert not (ROOT / "infrastructure" / "cloud" / "k8s" / "base" / "ueransim" / "values.yaml").exists()
    assert not (ROOT / "infrastructure" / "cloud" / "k8s" / "overlays" / "eks" / "ueransim-values.yaml").exists()
    assert not (ROOT / "archive" / "legacy-onprem" / "k8s" / "overlays" / "onprem" / "ueransim-values.yaml").exists()
