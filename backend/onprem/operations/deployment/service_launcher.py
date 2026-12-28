"""Linux process management shared by the Bash entry points (stdlib only)."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import ProxyHandler, build_opener

ROOT = Path(__file__).resolve().parents[4]


def dotenv(path: Path) -> dict[str, str]:
    """Read literal, single-line dotenv values. Never evaluate shell code."""
    values = {}
    if not path.exists():
        return values
    for number, line in enumerate(path.read_text(encoding="utf-8-sig").splitlines(), 1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].lstrip()
        key, sep, value = line.partition("=")
        key, value = key.strip(), value.strip()
        if not sep or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key):
            raise ValueError(f"Invalid dotenv assignment at line {number}")
        if value.startswith(("'", '"')):
            parts = shlex.split(value, comments=True)
            if len(parts) != 1:
                raise ValueError(f"Invalid dotenv value at line {number}")
            value = parts[0]
        else:
            value = re.split(r"\s+#", value, maxsplit=1)[0].rstrip()
        values[key] = value
    return values


def identity(pid: int) -> dict | None:
    try:
        # comm may contain spaces/parentheses; fields after the closing ')' are fixed.
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return {"pid": pid, "start_ticks": fields[19], "pgrp": int(fields[2]),
                "boot_id": Path("/proc/sys/kernel/random/boot_id").read_text().strip()}
    except (FileNotFoundError, ProcessLookupError):
        return None


def owned(record: dict | None) -> bool:
    return bool(record and identity(record["pid"]) == record and record["pgrp"] == record["pid"])


def group_alive(pgid: int) -> bool:
    for proc in Path("/proc").glob("[0-9]*/stat"):
        try:
            fields = proc.read_text().rsplit(")", 1)[1].split()
            if int(fields[2]) == pgid and fields[0] != "Z":
                return True
        except (FileNotFoundError, ProcessLookupError):
            pass
    return False


def stop_record(record: dict | None, *, grace_seconds: int = 10) -> None:
    if not owned(record):
        return  # PID reuse, reboot or an external service never grants ownership.
    pgid = record["pid"]
    try:
        os.killpg(pgid, signal.SIGTERM)
        deadline = time.monotonic() + grace_seconds
        while group_alive(pgid) and time.monotonic() < deadline:
            time.sleep(0.1)
        if group_alive(pgid):
            if identity(pgid) not in (None, record):
                raise RuntimeError("Process identity changed while waiting for shutdown")
            print(f"Process group {pgid} still running after {grace_seconds}s; sending SIGKILL", file=sys.stderr)
            os.killpg(pgid, signal.SIGKILL)
            deadline = time.monotonic() + 5
            while group_alive(pgid):
                if time.monotonic() >= deadline:
                    raise RuntimeError("Launcher-owned process group has not exited")
                time.sleep(0.1)
    except ProcessLookupError:
        pass


def write_state(path: Path, state: dict) -> None:
    pending = path.with_name(path.name + ".pending")
    pending.write_text(json.dumps(state, indent=2) + "\n")
    pending.chmod(0o600)
    pending.replace(path)


def free_port(host: str, port: int) -> None:
    with socket.socket() as sock:
        # A recently stopped HTTP listener leaves accepted connections in TIME_WAIT.
        # Match the server's address reuse; this still rejects an active listener.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((host, port))


def launch(command: str, cwd: Path, env: dict, logs: Path, name: str) -> tuple:
    with (logs / f"{name}.out.log").open("ab") as out, (logs / f"{name}.err.log").open("ab") as err:
        process = subprocess.Popen(["bash", "-c", command], cwd=cwd, env=env,
                                   stdin=subprocess.DEVNULL, stdout=out, stderr=err,
                                   start_new_session=True)
    record = identity(process.pid)
    if record is None:
        raise RuntimeError(f"{name} exited during startup; see logs")
    return process, record


def wait_ready(url: str, timeout: float, processes: list, *, legacy_health_url: str | None = None) -> None:
    opener = build_opener(ProxyHandler({}))
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if any(process.poll() is not None for process in processes):
            raise RuntimeError("A managed service exited; see logs")
        try:
            with opener.open(url, timeout=min(2, max(0.1, deadline - time.monotonic()))) as response:
                if legacy_health_url and (response.geturl() != url or
                        response.headers.get_content_type() != "text/plain" or response.read(4) != b"ok\n"):
                    raise RuntimeError("Unexpected response from external backend liveness endpoint")
                if response.status == 200:
                    return
        except HTTPError as exc:
            if legacy_health_url and exc.code in (404, 405):
                url, legacy_health_url = legacy_health_url, None
            exc.close()
        except (URLError, TimeoutError, OSError):
            pass
        time.sleep(0.2)
    raise RuntimeError(f"Readiness timed out: {url}")


def local_collector() -> bool:
    """True only while the `make observability-up` container itself publishes on this host's loopback."""
    def docker(*args: str) -> str:
        return subprocess.run(["docker", *args], capture_output=True, text=True, timeout=10,
                              check=True).stdout.strip()
    try:
        # A remote daemon's loopback is not ours; require a local unix socket.
        if not docker("context", "inspect", "--format", "{{.Endpoints.docker.Host}}").startswith("unix://"):
            return False
        return docker(
            "inspect", "--type", "container", "--format",
            '{{.State.Running}} {{index .Config.Labels "cityverse.stack"}}'
            '{{range index .NetworkSettings.Ports "3000/tcp"}} {{.HostIp}}:{{.HostPort}}{{end}}'
            '{{range index .NetworkSettings.Ports "4318/tcp"}}{{if eq .HostIp "127.0.0.1"}} {{.HostIp}}:{{.HostPort}}{{end}}{{end}}',
            "cityverse-observability") == "true observability 127.0.0.1:3000 127.0.0.1:4318"
    except (OSError, subprocess.SubprocessError):
        return False


def public_http_url(value: str) -> bool:
    """A plain http(s) base URL, safe for the browser bundle: no credentials, query or fragment."""
    if not re.fullmatch(r"https?://[A-Za-z0-9._\-\[\]:]+(/[A-Za-z0-9._~\-/]*)?", value):
        return False
    try:
        url = urlsplit(value)
        url.port  # raises on a malformed or out-of-range port
    except ValueError:
        return False
    return bool(url.hostname)


def start(args: argparse.Namespace, state_path: Path) -> None:
    if state_path.exists():
        raise RuntimeError("Runtime state exists; run scripts/stop.sh with the same --state-file first")
    env = {**dotenv(resolve(args.env_file)), **os.environ}
    if getattr(args, "native", False):
        env = native_environment(env, getattr(args, "native_environment", None))
    if not args.use_existing_backend and not env.get("OPENAI_API_KEY", "").strip():
        raise RuntimeError("Missing OPENAI_API_KEY (environment or --env-file)")
    for tool in ("node", "npm"):
        executable = shutil.which(tool, path=env.get("PATH"))
        if not executable or Path(executable).resolve().as_posix().startswith("/mnt/"):
            raise RuntimeError(f"Install Linux {tool} inside Ubuntu/WSL; Windows executables are unsupported")
    node_check = subprocess.run(["node", "-e", "const [a,b]=process.versions.node.split('.').map(Number);process.exit(a<22||(a===22&&b<12)?1:0)"], env=env)
    if node_check.returncode:
        raise RuntimeError("Linux Node.js >=22.12 is required")
    free_port(args.frontend_host, args.frontend_port)
    if not args.use_existing_backend:
        free_port(args.backend_host, args.backend_port)
    if not (ROOT / "frontend/node_modules").is_dir():
        raise RuntimeError("Missing frontend dependencies; run npm ci in frontend using Linux Node.js")
    if args.preflight_only:
        print("Preflight passed (configuration/tools/ports only; infra and HTTP readiness not checked)")
        return

    backend_url = f"http://{args.backend_host}:{args.backend_port}"
    frontend_url = f"http://{args.frontend_host}:{args.frontend_port}"
    logs = state_path.parent / "logs"
    logs.mkdir(parents=True, exist_ok=True)
    state = {"version": 1, "status": "starting", "backend": None, "frontend": None,
             "backend_url": backend_url, "frontend_url": frontend_url, "logs": str(logs)}
    processes = []
    try:
        write_state(state_path, state)
        readiness_path = "/api/system/health"
        if not args.use_existing_backend:
            backend_env = {**env, "CITYVERSE_HOST": args.backend_host, "CITYVERSE_PORT": str(args.backend_port),
                           "CITYVERSE_CORS_ORIGINS": f"http://localhost:{args.frontend_port},{frontend_url}",
                           "OPENAI_MODEL": env.get("OPENAI_MODEL") or "gpt-5.5"}
            # Any explicit OTLP endpoint (even empty) wins; never probe the port for unknown listeners.
            if not any(re.fullmatch(r"OTEL_EXPORTER_OTLP_(\w+_)?ENDPOINT", key) for key in env) and local_collector():
                backend_env["OTEL_EXPORTER_OTLP_ENDPOINT"] = "http://127.0.0.1:4318"
                env.setdefault("VITE_GRAFANA_URL", "http://127.0.0.1:3000")
                print("Telemetry: backend exports to the local stack; Grafana http://127.0.0.1:3000")
            command = args.backend_command or env.get("ONPREM_BACKEND_COMMAND")
            if not command:
                command = f"{shlex.quote(sys.executable)} -m backend.onprem.api.system.server"
                if getattr(args, "native", False):
                    readiness_path = "/api/system/live"
            process, state["backend"] = launch(command, ROOT, backend_env, logs, "backend")
            processes.append(process)
            write_state(state_path, state)
        if args.use_existing_backend:
            wait_ready(backend_url + "/api/system/live", args.readiness_timeout, processes,
                       legacy_health_url=backend_url + "/api/system/health")
        else:
            wait_ready(backend_url + readiness_path, args.readiness_timeout, processes)

        # REQ-002: only public build settings reach the frontend, never dotenv secrets.
        frontend_env = {key: env[key] for key in ("PATH", "HOME", "LANG", "LC_ALL", "TMPDIR") if key in env}
        frontend_env.update({"PORT": str(args.frontend_port), "FRONTEND_HOST": args.frontend_host,
                             "CITYVERSE_BACKEND_URL": backend_url, "VITE_API_URL": "",
                             "VITE_WS_URL": "",
                             "VITE_RUNTIME_PROFILE": "onprem"})
        if env.get("VITE_FREE5GC_WEBUI_URL"):
            frontend_env["VITE_FREE5GC_WEBUI_URL"] = env["VITE_FREE5GC_WEBUI_URL"]
        grafana_url = env.get("VITE_GRAFANA_URL", "")
        if grafana_url and not public_http_url(grafana_url):
            print("Ignoring VITE_GRAFANA_URL: expected a plain http(s) base URL", file=sys.stderr)
            grafana_url = ""
        # Set even when empty so Vite cannot substitute an unchecked value from a frontend env file.
        frontend_env["VITE_GRAFANA_URL"] = grafana_url
        command = args.frontend_command or env.get("ONPREM_FRONTEND_COMMAND") or "npm run build && exec npm run start"
        process, state["frontend"] = launch(command, ROOT / "frontend", frontend_env, logs, "frontend")
        processes.append(process)
        write_state(state_path, state)
        wait_ready(frontend_url + "/", args.readiness_timeout, processes)
        state["status"] = "ready"
        write_state(state_path, state)
        print(f"Backend: {backend_url}\nFrontend: {frontend_url}\nState: {state_path}\nLogs: {logs}")
    except BaseException:
        for name in ("frontend", "backend"):
            stop_record(state[name])
        for process in processes:
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                pass
        state_path.unlink(missing_ok=True)
        print(f"Startup failed; logs: {logs}", file=sys.stderr)
        raise


def native_environment(env: dict, staged_file: str | None) -> dict:
    """Native profile: fixed switches plus checked operator files (native_env.py)."""
    from . import native_env
    staged = native_env.read_staged(resolve(staged_file)) if staged_file else None
    environment, problems = native_env.build_native_environment(env, staged)
    if not problems:
        problems = native_env.deep_problems(environment)
    if problems:
        raise RuntimeError(native_env.format_problems(problems))
    return environment


def resolve(value: str) -> Path:
    path = Path(value).expanduser()
    return path if path.is_absolute() else ROOT / path


def main() -> int:
    if sys.platform != "linux":
        raise RuntimeError("Run these launchers inside Ubuntu/WSL")
    import fcntl
    os.umask(0o077)
    def interrupted(_signum, _frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, interrupted)
    parser = argparse.ArgumentParser(description="Ubuntu/WSL frontend/backend launcher; does not deploy infra")
    parser.add_argument("operation", choices=("start", "stop"))
    parser.add_argument("--shutdown-timeout", type=int, default=420,
                        help="Seconds to allow the owned backend to finish requests and journal shutdown")
    parser.add_argument("--state-file", default=".tmp/onprem/runtime.json")
    parser.add_argument("--env-file", default=".env")
    parser.add_argument("--backend-host", default="127.0.0.1")
    parser.add_argument("--backend-port", type=int, default=8000)
    parser.add_argument("--frontend-host", default="127.0.0.1")
    parser.add_argument("--frontend-port", type=int, default=5173)
    parser.add_argument("--backend-command")
    parser.add_argument("--frontend-command")
    parser.add_argument("--use-existing-backend", action="store_true")
    parser.add_argument("--preflight-only", action="store_true")
    parser.add_argument("--native", action="store_true",
                        help="Start the backend with the native runtime profile (see native_env.py)")
    parser.add_argument("--native-environment",
                        help="environment.json from commission_city (implies --native)")
    parser.add_argument("--readiness-timeout", type=float, default=120)
    args = parser.parse_args()
    args.native = args.native or bool(args.native_environment)
    if args.shutdown_timeout < 1:
        parser.error("--shutdown-timeout must be positive")
    if args.native and args.use_existing_backend:
        parser.error("--native configures the launched backend; it cannot be combined with --use-existing-backend")
    if not (1 <= args.backend_port <= 65535 and 1 <= args.frontend_port <= 65535 and args.readiness_timeout > 0):
        parser.error("Ports must be 1..65535; readiness timeout must be positive")
    state_path = resolve(args.state_file)
    state_path.parent.mkdir(parents=True, exist_ok=True)
    with state_path.with_name(state_path.name + ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.operation == "start":
            start(args, state_path)
        elif state_path.exists():
            state = json.loads(state_path.read_text())
            for name in ("frontend", "backend"):
                stop_record(state.get(name), grace_seconds=args.shutdown_timeout if name == "backend" else 10)
            state_path.unlink()
            print("Stopped launcher-owned services; infra and external backend unchanged")
        else:
            print("No runtime state; nothing to stop")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        print("Launcher interrupted", file=sys.stderr)
        raise SystemExit(130)
    except (RuntimeError, ValueError, OSError, subprocess.SubprocessError) as exc:
        # Do not print commands or dotenv content, which can contain credentials.
        detail = f" (errno={exc.errno})" if isinstance(exc, OSError) else ""
        print(f"Launcher failed: {type(exc).__name__}{detail}" if not isinstance(exc, RuntimeError) else str(exc), file=sys.stderr)
        raise SystemExit(1)
