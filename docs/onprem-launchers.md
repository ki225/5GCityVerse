# On-prem launchers

After full network deletion, reconcile any retained, quarantined pre-traffic
scenario using the [guarded recovery command](deleted-network-recovery.md)
before starting the backend against its original databases. For commands against a running backend, see the [local operator guide](operator-local.md).

## Stop applications and controllers

Run in Ubuntu from the repository root. Use the actual launcher's state path;
the standard application record is `.tmp/onprem/runtime.json`. Complete any owned UE/traffic
release before stopping a backend you intend to retain. Namespace teardown
below removes the complete network deployment instead.

```bash
# Use the controller state directory selected when starting this deployment.
NATIVE_STATE_DIR=${CITYVERSE_NATIVE_STATE_DIR:-/var/lib/cityverse/operator-native}
CONTROLLER_WORKSPACE=$(sudo python3 -c 'import json,pathlib,sys; p=pathlib.Path(sys.argv[1]); print(json.loads(p.read_text()).get("workspace",sys.argv[2]) if p.exists() else sys.argv[2])' "$NATIVE_STATE_DIR/controller-processes.json" "$PWD")
# Root-owned deployments require sudo; custom runs must pass their actual record.
sudo bash scripts/onprem/stop-resource-controllers.sh \
  --state-file "$NATIVE_STATE_DIR/controller-processes.json" \
  --workspace "$CONTROLLER_WORKSPACE" --apply
sudo ./scripts/stop.sh --state-file .tmp/onprem/runtime.json
```

`stop-resource-controllers.sh` defaults to a read-only identity check without
`--apply`. It verifies boot ID, PID/start ticks/process group, exact controller
module, workspace and port, then sends normal termination with a bounded grace
period. It marks the private controller record stopped and retains all
configuration, credentials and journals. The normal launcher stop removes its
active runtime record; logs and databases remain. Use `sudo` when the original
launcher/state belongs to root; otherwise use its original owner.

Extra native forwards are in the native supervisor's group and stop with it.

These stops do not remove Kubernetes resources. Continue with the explicit
[network teardown and host-link cleanup](../infrastructure/onprem/README.md#shutdown-and-remove-the-project-network).
No `pkill python/node`, Docker prune, kubeadm reset or WSL shutdown is involved.

Requirements REQ-S1/S2 and REQ-P1 are implemented in the new stop scripts.
They use a minimal CLI pattern; `bash -n` and system ShellCheck passed.

## Native backend

For a fresh reference city, use the [backend-managed installation](../README.md#on-prem-deployment).
It generates the observation inputs and enrolls the journals on the Kubernetes
node. The manual staging example below is for operators supplying their own
commissioned sources.

The plain launcher starts an application-only backend: native runtime, AI
actions and city infrastructure all answer `not_configured`. `--native` starts
the same backend with the native profile from
[native environment validation](../backend/onprem/operations/deployment/native_env.py):

- It sets `CITYVERSE_ONPREM_RUNTIME=kubeadm`, `CITYVERSE_ONPREM_EVIDENCE_MODE=native`,
  `CITYVERSE_ONPREM_UE_MUTATIONS_ENABLED=true`,
  `CITYVERSE_ONPREM_SCENARIO_ROUNDS_ENABLED=true`,
  `CITYVERSE_ONPREM_RAN_BACKEND=free-ran-ue` and `CITYVERSE_ONPREM_PROFILE=wsl-kubeadm`.
  A conflicting value already in the environment is reported, not overridden silently.
- It requires, and checks before anything starts: `KUBECONFIG`, the staged
  T01 files (`CITYVERSE_T01_BOOTSTRAP_COMMISSION_FILE`,
  `CITYVERSE_T01_DEPLOYMENT_SOURCES_FILE`, `CITYVERSE_T01_OBSERVATION_SOURCES_FILE`,
  `CITYVERSE_CITY_INPUTS_FILE`, `CITYVERSE_HOST_ADMISSION_POLICY_FILE`,
  `CITYVERSE_ONPREM_UE_STATE_FILE`, `CITYVERSE_LOCAL_STATE_FILE`),
  `CITYVERSE_INTENT_CONFIG_FILE` (with `providers.qos`, `budgets`, `targets`,
  one id per `authority` list and `scenario_ai_iteration`),
  `CITYVERSE_ONPREM_CITY_INFRASTRUCTURE_POLICY_FILE`,
  `CITYVERSE_ONPREM_POLICY_JOURNAL_INVENTORY`, `OPENAI_API_KEY` and
  `OPENAI_MODEL=gpt-5.5`. Each missing or invalid item is printed by name with
  how to produce it; values are never printed. Template values starting with
  `REPLACE_` count as unfilled.
- When the shallow checks pass, it loads the commission with the backend's own
  `load_commission` and prints its refusal reason, if any.

```bash
# 1. City + commission templates with absolute paths for this host
python3 infrastructure/onprem/examples/city-20ue/generate.py materialize   --context <kube-context> --output /secure/city-20ue
# 2. Stage commission/deployment/observation sources (host deployment-sources template required)
# Set RENDER_DIR to the output directory of the matching render.sh run.
python3 -m backend.onprem.operations.deployment.native_runtime --stage-sources \
  --current-city-inputs /secure/city-20ue/city-inputs.json \
  --commission-template /secure/city-20ue/commission-template.json \
  --deployment-sources-template /secure/sources/deployment-sources.json \
  --chart-directory "${RENDER_DIR:?set RENDER_DIR}/cityverse-onprem-0.2.0.tgz" \
  --output-directory /secure/staged-20ue
# 3. Review journal enrollment, then apply it for this staged host policy
python3 -m backend.onprem.operations.deployment.native_runtime --prepare-journals --environment-file /secure/staged-20ue/environment.json
python3 -m backend.onprem.operations.deployment.native_runtime --prepare-journals --environment-file /secure/staged-20ue/environment.json --apply
# 4. Check environment (exit code 2 when incomplete)
bash scripts/onprem/check-native-env.sh --env-file .env   --native-environment /secure/staged-20ue/environment.json --deep
# 5. Start (also accepts --preflight-only)
./scripts/setup.sh --start --native-environment /secure/staged-20ue/environment.json
```

`--native-environment` implies `--native`; `--native` alone reads every value
from the environment or `--env-file`. `--native` cannot be combined with
`--use-existing-backend`. Variable names are listed in
[`.env.native.example`](../.env.native.example); the intent,
infrastructure-policy and journal-inventory templates are in
[`infrastructure/onprem/examples/city-20ue/operator/`](../infrastructure/onprem/examples/city-20ue/operator/).

The check proves the configuration is present and well formed. It does not
contact Kubernetes, free5GC or the QoS controller; bootstrap readiness and
native evidence remain runtime gates (`GET /api/onprem/bootstrap`).

An already populated deployment keeps its commissioned roster and journals:
changing a populated binding (for example the original 100-UE roster) to 20 is
not a configuration-only continuation. The compiler remains count-driven.

The retired fixed-topology launchers are removed and are not runnable:
`start-native-stack.py`, `start_native_backend.py`, `prepare-native-resources.py`,
`commission_traffic_manager.py`.

### Recovery evidence and one-time maintenance

Retained identity-checked stop/recovery tools do not provide old startup paths.
The fixed four-UPF compiler/resume module, `check_fru_native_zero.py`,
`collect_fresh_native_release.py`, `legacy_native_evidence.py` and
`initialize-native-empty.py` are removed. Backups and original records remain
historical evidence, not active bootstrap authority. One-time deployment cleanup
does not install a permanent migration API or fabricate traffic leases.
See [T01 retirement checkpoint](5g-intent-tasks/T01-implementation-status.md#previous-checkpoint--old-deployment-retired).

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
`-m backend.onprem.api.server`. Without `--native` this application-only mode
disables local Kubernetes integration; neither mode deploys infra or validates
native 5GC (see "Native backend" above).
Frontend runs `npm run build` then `npm run start` (`server.mjs`). Its listener
and API proxy receive `PORT`, `FRONTEND_HOST`, and `CITYVERSE_BACKEND_URL`.

For an independently commissioned backend already running:

```bash
./scripts/setup.sh --start --use-existing-backend --backend-port 8000
```

This checks the backend's plain-text `/livez` response and launches only the
frontend. A backend that returns 404 or 405 for `/livez` uses its original
`/health` check. The external backend retains its own process lifecycle.
Do not pass the retired native launcher as a custom command. Custom commands
remain explicit operator choices and do not establish T01 commissioning.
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
Startup waits for the managed native backend's `/livez` and the frontend's
`/`. Application-only, external and custom backends use `/health`. A failed startup cleans owned
groups. Stop sends TERM, then KILL after a bounded grace period. It never
scans ports to kill services. Commands must not daemonize or escape their
process group. Complete native UE/traffic cleanup before stopping its backend.
Stop does not remove infra. Preflight checks tools/configuration/ports only.

Migration scope and verification:

| Requirement | Implementation |
| --- | --- |
| REQ-001: Ubuntu Bash entry points | `scripts/setup.sh --start`, `scripts/stop.sh`; Linux-only stdlib helper |
| REQ-002: frontend listener/proxy and secret boundary | explicit public environment allowlist and current `server.mjs` variables |
| REQ-003: owned lifecycle and failure cleanup | lock, process groups, boot/PID/start-time identity, bounded readiness |

```bash
bash scripts/onprem/check-native-env.sh --help
shellcheck scripts/setup.sh scripts/stop.sh
bash -n scripts/setup.sh
bash -n scripts/stop.sh
```

The scripts use custom generation because lifecycle/state management crosses
Bash and Python. [Ref: docs/bash-scripting-guide.md -> Strict Mode and Error Handling]
from the `bash-script-generator` skill. WSL validation uses direct Bash syntax
checks and system ShellCheck; the skill's validator wrapper has CRLF endings.

## Historical R95 evidence (not T01 readiness) (2026-10-27)

The deployed R95 trial completed five genuine AI cycles with 50 UEs, then
3601.047 real seconds of persistent traffic with zero failed native windows.
The independent strict receipt verifier passed; cleanup was verified and the
fleet returned to zero. This was a normal no-write policy-maintained scenario,
not a constrained QER-effect or capacity promotion. Evidence is retained in
`.tmp/live-soak-20261026-r95b/`, including `report.html` and `e2e-audit.json`.
The original runner summary remains failed because it compared a stale local
sequence after the blocking hold hook. The runner now rereads and fences the
current owner before stop; 43 related regression tests passed. That harness
fix has not itself been rerun through another full hour.

Topology polling uses `RoundLedger.ownership_control` rather than hydrating
historical reports. The tuned worker publishes its release file atomically
and keeps timeout children in the verified supervisor process group. The
Linux backend inherits `MALLOC_ARENA_MAX=4`, `MALLOC_MMAP_THRESHOLD_=131072`,
and `MALLOC_TRIM_THRESHOLD_=131072` from its launch environment, before Python
starts; setting these later through backend dotenv loading is insufficient.
During the hour, RSS ranged from 283.61 to 383.59 MiB, with 300.09 MiB at
start and 318.85 MiB at end. Historical hydration counters stayed zero. The
small positive trend does not establish all-day memory stability. Early
external iperf syscall tracing is disclosed in the report.


### R101 controlled AI slicing evidence (2026-10-27)

The controlled 50-UE probe completed five genuine AI evaluations: one concert-group QER intervention and four monitored holds. Fixed offered traffic was 100 kbps per UE per direction against a deliberately installed 50 kbps fixture. The six treatment UEs increased aggregate UL/DL receiver throughput from approximately 0.3168 to 0.6015 Mbps; all five net gains were 89.89–89.90 percentage points, and the largest protected-group regression was 0.018%. Original QER/PDR restoration, fixture release, generation-289 fleet zero, empty queue and clear quarantine were independently verified. This does not promote capacity or establish natural-congestion/application-SLA performance.

R98 stopped after three successful effect evaluations when accumulated closed traffic scratch exceeded the N6 64Mi EmptyDir limit. Recovery now supports exact terminal evicted receiver identities and excludes terminal historical Pods from live receiver selection. R101 retains the 64Mi limit and reclaims only already-closed reservations past their immutable collection deadline plus 60 seconds. All four N6 Pods stayed unchanged with zero restarts, peaked at no more than 1.56 MiB of scratch, and each reclaimed 35 reservations.

The original R101 runner summary remains failed: its final verifier assumed a nonpersistent passed outcome and immediate clean terminal UI. The live execution and cancelled-after-five-cycles receipts were not rewritten. A corrected strict verifier, separately captured read-only terminal UI, and independent cross-group audit accepted the same native evidence; original receipt SHA256 values were checked. See `.tmp/ai-slicing-20261027-r96/report.html`, `r101/acceptance-summary.json`, `r101/audit-receipts-v2/verification.json`, and `r101/final-readback.json`. The 43 persistent-verifier regression tests pass. The full batch suite still has the same 32 failures reproduced with the prior code; the separate health AI indicator remains unverified despite verified agent response provenance. These are not claims of complete production readiness.
