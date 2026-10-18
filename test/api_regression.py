"""Run the on-prem HTTP/WebSocket API regression suite without a live lab."""
import argparse
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    # Preserve existing operator command lines; this runner is always API only.
    parser.add_argument("--backend-only", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--wsl-distro", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    command = [sys.executable, "-m", "pytest", "test/api", "-q", "--tb=short",
               "--basetemp", str(output / "pytest-tmp"), "--junitxml", str(output / "api.xml")]
    summary = {"scope": "onprem-api-regression", "status": "running", "jobs": []}
    try:
        with (output / "api.log").open("w", encoding="utf-8") as log:
            result = subprocess.run(command, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, timeout=120)
        summary["jobs"].append({"name": "api", "exitCode": result.returncode})
        summary["status"] = "passed" if result.returncode == 0 else "failed"
    except subprocess.TimeoutExpired:
        summary.update(status="failed", error="API regression exceeded 120 seconds")
    finally:
        (output / "summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print("API regression:", summary["status"], "—", output)
    return 0 if summary["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
