# On-prem local launcher

PowerShell entry points for running the local on-prem application shell on Windows.

```powershell
.\scripts\onprem\Start-OnPrem.ps1 -PreflightOnly
.\scripts\onprem\Start-OnPrem.ps1
.\scripts\onprem\Start-OnPrem.ps1 -UseLocalKubernetes
.\scripts\onprem\Start-OnPrem.ps1 -UseExistingBackend
.\scripts\onprem\Stop-OnPrem.ps1
```

Defaults:

- backend: `http://127.0.0.1:8000`
- frontend: `http://127.0.0.1:5173`
- backend command: `python backend/onprem_server.py`
- frontend command: `npm run dev -- --host 127.0.0.1 --port 5173`

The launcher reads root `.env` by default. It requires `GOOGLE_AI_STUDIO_API_KEY` and passes it only to the backend process, also exposing it as `GEMINI_API_KEY` for the current Google adapter. If `GEMINI_MODEL` is omitted, the launcher uses `gemini-3.6-flash`. `-BackendHost` and `-BackendPort` are passed to `backend/onprem_server.py` as `CITYVERSE_HOST` and `CITYVERSE_PORT`. The frontend receives only Vite public endpoint variables, including `VITE_RUNTIME_PROFILE=onprem`.

Pass `-UseLocalKubernetes` when the backend should talk to the local kind/free5GC runtime. This uses repo-local defaults only for that opt-in path: `.cache\onprem\kubeconfig`, context `kind-5gcityverse-onprem`, `.tools\kubectl-1.34.0\kubectl.exe`, and namespace `free5gc`. The launcher checks that namespace through the explicit kubeconfig/context and injects `CITYVERSE_LOCAL_KUBERNETES_ENABLED=true`, `CITYVERSE_KUBECONFIG`, `CITYVERSE_KUBE_CONTEXT`, `CITYVERSE_KUBECTL`, and `CITYVERSE_KUBE_NAMESPACE` into the managed backend process. Without that switch, it forces `CITYVERSE_LOCAL_KUBERNETES_ENABLED=false` for the backend so a parent shell or `.env` cannot accidentally enable live-cluster access. It refuses non-local contexts and does not read or switch the user's default kube context.

`-UseLocalKubernetes` cannot be combined with `-UseExistingBackend`, because an already-running backend on `127.0.0.1:8000` cannot receive the new environment contract. Stop that backend first, then restart with `.\scripts\onprem\Start-OnPrem.ps1 -UseLocalKubernetes`.

Runtime state and logs are written under `.tmp/onprem/`. Use `-StateFile` to write a separate runtime state file for isolated validation. The start script writes a pending state before readiness, waits for backend `/health` and the Vite root page, then marks the state ready. If readiness fails, it stops launcher-owned processes; if anything remains alive, it retains recovery state for `Stop-OnPrem.ps1`. The stop script only stops the recorded PIDs and their child processes after checking the recorded start times.

Use `-UseExistingBackend` when another terminal or agent already owns `127.0.0.1:8000`; the launcher will start only the frontend and the stop script will leave that backend alone.
