# On-prem launchers

## Current native kubeadm runtime

The current native evidence/UE workflow uses `start_native_backend.py` against
the explicit kubeadm context, not the legacy kind switch described below.

```powershell
python scripts/onprem/start_native_backend.py --check-only
python scripts/onprem/start_native_backend.py --enable-mutations --enable-traffic --policy-forwards
```

The second command enables controller operations for future UI requests; it does
not submit UE intent. Keep it running. Ctrl-C stops only its owned backend and
loopback forwards. `--policy-forwards` exposes observation/callback transports;
it does not enable static or AI policy capabilities. Admission remains subject
to the backend's verified/commissioning gates, not the 500-UE application budget.

This launcher inherits the parent process environment. Its backend child loads
root `.env` with `override=False`: a parent environment value wins over `.env`.
It does not read a separate `-EnvFile`. The current native UE controller and
four baseline gNBs use free-ran-ue. Do not switch the UE image while owned UEs or
traffic remain: cleanup checks the Pod image identity. Restarting the backend
does not render or apply AMF Deployments. See the
[AMF patch boundary](../../infrastructure/onprem/kubeadm/patches/amf-stale-context-map.md)
for the separate AMF overlay.

The application request ceiling is 500 UEs across baseline plus all five
events. Trusted, explicit commissioning may set a candidate admission ceiling
of 100, 250, or 500 UEs, but `verifiedMaxUes` remains 1. This changes request
validation, not the verified capacity or policy scope: the current batch
traffic worker still has a 50-UE/100-job bound and AI policy commissioning
remains limited to its existing two-UE profile. The separate private free-ran-ue
500-UE attach/PDU/N6 result cannot validate a 500-UE web scenario or AI
decision/effect E2E.

## Local browser shell

PowerShell entry points for running the local on-prem application shell on Windows.
These launch the app without selecting or validating a Kubernetes cluster. Use the native supervisor above for kubeadm evidence and UE control.

```powershell
.\scripts\onprem\Start-OnPrem.ps1 -PreflightOnly
.\scripts\onprem\Start-OnPrem.ps1
.\scripts\onprem\Start-OnPrem.ps1 -UseExistingBackend
.\scripts\onprem\Stop-OnPrem.ps1
```

Defaults:

- backend: `http://127.0.0.1:8000`
- frontend: `http://127.0.0.1:5173`
- backend command: `python -m backend.onprem.api.server`
- frontend command: `npm run dev -- --host 127.0.0.1 --port 5173`

The launcher reads root `.env` by default. It requires `OPENAI_API_KEY` and passes it only to the backend process. If `OPENAI_MODEL` is omitted, the launcher uses `gpt-5.5`; other model IDs are rejected. `-BackendHost` and `-BackendPort` are passed to `backend.onprem.api.server` as `CITYVERSE_HOST` and `CITYVERSE_PORT`. The frontend receives only Vite public endpoint variables, including `VITE_RUNTIME_PROFILE=onprem`.

The shell forces `CITYVERSE_LOCAL_KUBERNETES_ENABLED=false`; it does not select or validate the current kubeadm evidence/UE contract. The prior kind-specific switch is preserved in the [archived launcher](../../archive/legacy-onprem/scripts/Start-OnPrem.ps1) pending live E2E acceptance.

Runtime state and logs are written under `.tmp/onprem/`. Use `-StateFile` to write a separate runtime state file for isolated validation. The start script writes a pending state before readiness, waits for backend `/health` and the Vite root page, then marks the state ready. If readiness fails, it stops launcher-owned processes; if anything remains alive, it retains recovery state for `Stop-OnPrem.ps1`. The stop script only stops the recorded PIDs and their child processes after checking the recorded start times.

Use `-UseExistingBackend` when another terminal or agent already owns `127.0.0.1:8000`; the launcher will start only the frontend and the stop script will leave that backend alone.
