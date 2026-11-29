# On-prem launchers

Run the cold start with the artifact paths in the [deployment guide](../README.md#on-prem-deployment). Save the printed STATE directory. Setup renders the city, provisions subscribers and registers resident UEs in parallel.

To restart the API and frontend for the same installation, load the generated operator environment and use the recorded state file.

```bash
source "$STATE/operator.env"
./scripts/setup.sh --check --env-file .env --native-environment "$STATE/environment.json" --deep
./scripts/setup.sh --start --native-environment "$STATE/environment.json" --state-file "$STATE/runtime.json"
./scripts/stop.sh --state-file "$STATE/runtime.json"
```

For full removal, end the running round and run `sudo ./scripts/destroy.sh --state-dir "$STATE" --yes`. Destroy checks the namespace, host links and listener ports.

## Ubuntu application launchers

Run inside Ubuntu from the repository root:

```bash
./scripts/setup.sh --start --preflight-only
./scripts/setup.sh --start
./scripts/stop.sh
```

Requires Linux Python 3.10+, Linux Node.js >=22.12, npm, and frontend dependencies
installed with `cd frontend && npm ci`. Activate the backend virtualenv first,
or set `ONPREM_PYTHON=/path/to/venv/bin/python`. Windows Node/npm under `/mnt/`
are rejected. The PowerShell launchers have been removed.

Defaults: backend `http://127.0.0.1:8000`, frontend `http://127.0.0.1:5173`.
The default backend command is the selected Python's
`-m backend.onprem.api.system.server`. Without `--native` this application-only mode
disables local Kubernetes integration; neither mode deploys infra or validates
native 5GC (see "Native backend" above).
Frontend runs `npm run build` then `npm run start` (`server.mjs`). Its listener
and API proxy receive `PORT`, `FRONTEND_HOST`, and `CITYVERSE_BACKEND_URL`.

For an independently commissioned backend already running:

```bash
./scripts/setup.sh --start --use-existing-backend --backend-port 8000
```

This checks the backend's plain-text `/api/system/live` response and launches only the
frontend. A backend that returns 404 or 405 for `/api/system/live` uses its original
`/api/system/health` check. The external backend retains its own process lifecycle.
Do not pass the retired native launcher as a custom command. Custom commands
remain explicit operator choices and do not establish city commissioning.
The app-only development path is retained; infrastructure is separately managed.

Options (`--help` lists all): `--env-file`, `--backend-host`, `--backend-port`,
`--frontend-host`, `--frontend-port`, `--backend-command`, `--frontend-command`,
`--state-file`, `--readiness-timeout` (default 120 seconds per service).
Command overrides also support `ONPREM_BACKEND_COMMAND` and
`ONPREM_FRONTEND_COMMAND`. Pass the same `--state-file` to stop isolated runs.

Root `.env` or `--env-file` supports literal single-line dotenv values, with
no shell execution or variable expansion. Existing environment values win.
Managed backends require `OPENAI_API_KEY`; default model is `gpt-5.5` if unset.
The frontend receives only a public environment allowlist. Runtime state
contains process identities and URLs, not commands or dotenv values. Keep
credentials out of command arguments.

State/logs default to `.tmp/onprem/runtime.json` and `.tmp/onprem/logs/`.
The stdlib helper `service_launcher.py` serializes operations with a lock and
uses isolated Linux process groups with boot ID/PID/start-time checks.
Startup waits for the managed native backend's `/api/system/live` and the frontend's
`/`. Application-only and custom managed backends use `/api/system/health`. A failed startup cleans owned
groups. Stop sends TERM, then KILL after a bounded grace period. It never
scans ports to kill services. Commands must not daemonize or escape their
process group. Complete native UE/traffic cleanup before stopping its backend.
Stop does not remove infra. Preflight checks tools/configuration/ports only.
