#!/usr/bin/env bash
set -euo pipefail
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
python_bin=${ONPREM_PYTHON:-python3}
command -v "$python_bin" >/dev/null || { printf 'Missing Linux Python: %s\n' "$python_bin" >&2; exit 1; }
PYTHONPATH="$script_dir/..${PYTHONPATH:+:$PYTHONPATH}" exec "$python_bin" -m backend.onprem.operations.deployment.service_launcher stop "$@"
