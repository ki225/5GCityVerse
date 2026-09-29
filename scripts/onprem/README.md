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
to the backend's verified/commissioning gates, not the 50-UE application budget.

This launcher inherits the parent process environment. Its backend child loads
root `.env` with `override=False`: a parent environment value wins over `.env`.
It does not read a separate `-EnvFile`. For a reviewed UE-only source patch, set
`CITYVERSE_ONPREM_UERANSIM_IMAGE` to its actual imported `repository@sha256:…`
manifest digest before launch. A Docker config ID is not that digest. Confirm
the image is available on the RAN node, and retain the original digest for
rollback. The UE override does not change any gNB image.

Only switch image configuration after all owned UEs and traffic have been
released. Cleanup intentionally compares each Pod against the configured image;
changing it mid-round can block safe retirement. Restarting the backend does not
render or apply AMF Deployments. The AMF renderer still uses its official image
lock, so a later full render/apply would need the separately recorded patch
overlay; do not silently replace a lock digest with another repository's digest.
See the [AMF patch boundary](../../infrastructure/onprem-kubeadm/patches/amf-stale-context-map.md)
and [UERANSIM patch boundary](../../infrastructure/onprem-kubeadm/patches/ueransim-cell-category.md).

## Legacy local application shell

PowerShell entry points for running the local on-prem application shell on Windows.
These remain in the repository but are not the current native kubeadm supervisor.

```powershell
.\scripts\onprem\Start-OnPrem.ps1 -PreflightOnly
.\scripts\onprem\Start-OnPrem.ps1
.\scripts\onprem\Start-OnPrem.ps1 -UseExistingBackend
.\scripts\onprem\Stop-OnPrem.ps1
```

Defaults:

- backend: `http://127.0.0.1:8000`
- frontend: `http://127.0.0.1:5173`
- backend command: `python backend/onprem_server.py`
- frontend command: `npm run dev -- --host 127.0.0.1 --port 5173`

The launcher reads root `.env` by default. It requires `OPENAI_API_KEY` and passes it only to the backend process. If `OPENAI_MODEL` is omitted, the launcher uses `gpt-6-luna`. `-BackendHost` and `-BackendPort` are passed to `backend/onprem_server.py` as `CITYVERSE_HOST` and `CITYVERSE_PORT`. The frontend receives only Vite public endpoint variables, including `VITE_RUNTIME_PROFILE=onprem`.

The retained `-UseLocalKubernetes` implementation is kind-specific (context
`kind-5gcityverse-onprem`) and must not be used for the current kubeadm runtime.
Use the native supervisor above instead. Without that legacy switch, the shell
forces `CITYVERSE_LOCAL_KUBERNETES_ENABLED=false`; it does not select or validate
the current kubeadm evidence/UE contract.

`-UseLocalKubernetes` cannot be combined with `-UseExistingBackend`, because an already-running backend on `127.0.0.1:8000` cannot receive the new environment contract. Stop that backend first, then restart with `.\scripts\onprem\Start-OnPrem.ps1 -UseLocalKubernetes`.

Runtime state and logs are written under `.tmp/onprem/`. Use `-StateFile` to write a separate runtime state file for isolated validation. The start script writes a pending state before readiness, waits for backend `/health` and the Vite root page, then marks the state ready. If readiness fails, it stops launcher-owned processes; if anything remains alive, it retains recovery state for `Stop-OnPrem.ps1`. The stop script only stops the recorded PIDs and their child processes after checking the recorded start times.

Use `-UseExistingBackend` when another terminal or agent already owns `127.0.0.1:8000`; the launcher will start only the frontend and the stop script will leave that backend alone.
