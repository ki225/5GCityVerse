#!/usr/bin/env bash
# One-command cold start of the 20-UE reference city, following README.md:
# images -> city/render -> commission -> launcher -> bootstrap + subscribers -> ready.
#
# Run as root from the repository root (one sudo prompt for the whole run):
#   make && ./scripts/setup.sh [--yes]
# Images default to ~/cityverse-images (written by `make`). Override with
#   [--gnb-artifact-dir DIR] [--traffic-manager-archive FILE]
#   [--webconsole-credentials FILE] [--nf-dir DIR] [--enable-pcc (uses managed-{amf,pcf}.tar)]
#   [--smf-archive FILE] [--pcf-archive FILE] [--amf-archive FILE]  (replace one traced NF)
#   [--nf-otlp-endpoint http(s)://host:port]  (default: local cityverse-observability, if running)
#
# Standalone operations: ./scripts/setup.sh [--onprem] --check|--start [options]
# Use --yes for unattended commissioning. The server brings up core and RAN,
# then registers the complete resident roster in one request.
set -euo pipefail
umask 077

usage() { sed -n '2,17p' "$0" | sed 's/^# \{0,1\}//'; exit "${1:-2}"; }

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
if [[ ${1:-} == --onprem ]]; then shift; fi
case ${1:-} in
  --check) shift; exec bash "$script_dir/onprem/check-native-env.sh" "$@" ;;
  --start)
    shift
    python_bin=${ONPREM_PYTHON:-python3}
    command -v "$python_bin" >/dev/null || { printf 'Missing Linux Python: %s\n' "$python_bin" >&2; exit 1; }
    PYTHONPATH="$script_dir/..${PYTHONPATH:+:$PYTHONPATH}" exec "$python_bin" -m backend.onprem.operations.deployment.service_launcher start "$@"
    ;;
esac

# Re-run through sudo so the user only types ./scripts/setup.sh
if [[ $EUID -ne 0 ]]; then exec sudo -- "$0" "$@"; fi
_home=$(getent passwd "${SUDO_USER:-root}" | cut -d: -f6)
IMG_DIR=${CITYVERSE_IMAGES_DIR:-$_home/cityverse-images}
NODE_BIN='' GNB_DIR=$IMG_DIR/ue TM_ARCHIVE=$IMG_DIR/traffic-manager.oci.tar
WEB_CREDS=${CITYVERSE_ONPREM_WEBCONSOLE_CREDENTIALS_FILE:-$IMG_DIR/webconsole-login.json}
NF_DIR=$IMG_DIR/nf NF_OTLP='' ENABLE_PCC=0 ASSUME_YES=0
declare -A NF=()   # NF name -> docker save archive
KUBECONFIG_PATH=/etc/kubernetes/admin.conf PY='' TIMEOUT_MIN=240 INTERVAL=1
FRONTEND_PORT=5173 BACKEND_PORT=8000
while [[ $# -gt 0 ]]; do
  case $1 in
    --gnb-artifact-dir) GNB_DIR=$2; shift 2;;
    --traffic-manager-archive) TM_ARCHIVE=$2; shift 2;;
    --webconsole-credentials) WEB_CREDS=$2; shift 2;;
    --nf-dir) NF_DIR=${2:?--nf-dir needs a directory}; shift 2;;  # written by `make image-nf`
    --smf-archive) NF[smf]=${2:?--smf-archive needs a file}; shift 2;;  # docker save cityverse/smf:managed-session-qos
    --pcf-archive) NF[pcf]=${2:?--pcf-archive needs a file}; ENABLE_PCC=1; shift 2;;
    --enable-pcc) ENABLE_PCC=1; shift;;
    --amf-archive) NF[amf]=${2:?--amf-archive needs a file}; shift 2;;  # traced AMF; PCC needs the N1 Content-ID fixed one
    --nf-otlp-endpoint) NF_OTLP=${2:?--nf-otlp-endpoint needs a URL}; shift 2;;  # validated by build-images.py
    --python) PY=$2; shift 2;;
    --node-bin-dir) NODE_BIN=$2; shift 2;;            # Linux node/npm 22.12+; default: newest ~/.nvm install
    --kubeconfig) KUBECONFIG_PATH=$2; shift 2;;
    --timeout-minutes) TIMEOUT_MIN=$2; shift 2;;      # bootstrap + subscriber wall-clock limit
    --retry-interval) INTERVAL=$2; shift 2;;          # seconds between status polls
    --yes) ASSUME_YES=1; shift;;
    -h|--help) usage 0;;
    *) echo "Unknown option: $1" >&2; usage;;
  esac
done

die() { printf '\n[setup] FAILED: %s\n' "$*" >&2; [[ -n ${LOG:-} ]] && printf 'FAILED: %s\n' "$*" >>"$LOG"; exit 1; }
[[ $EUID -eq 0 ]] || die "run with sudo (one prompt covers the whole run)"
OWNER=${SUDO_USER:-}
[[ -n $OWNER && $OWNER != root ]] || die "run through sudo from the deploying user's account"
OWNER_HOME=$(getent passwd "$OWNER" | cut -d: -f6)
REPO=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$REPO"
PY=${PY:-$OWNER_HOME/.venvs/5gcityverse-onprem/bin/python}
VENV_BIN=$(dirname "$PY")
# sudo resets PATH, so the owner's nvm-installed Linux node is not visible, and the
# launcher rejects any node/npm under /mnt (Windows executables).
if [[ -z $NODE_BIN ]]; then
  NODE_BIN=$(ls -d "$OWNER_HOME"/.nvm/versions/node/v*/bin 2>/dev/null | sort -V | tail -n1 || true)
  if [[ -z $NODE_BIN ]]; then
    n=$(PATH=/usr/local/bin:/usr/bin:/bin command -v node || true)
    [[ -z $n ]] || NODE_BIN=$(dirname "$n")
  fi
fi
CITY="$REPO/infrastructure/onprem/examples/city-20ue"
API="http://127.0.0.1:$BACKEND_PORT"
export KUBECONFIG=$KUBECONFIG_PATH

T0=$(date +%s); STAGE_NAME="" STAGE_T=""
log() { local line; line="$(date '+%F %T') $*"; echo "$line"; [[ -n ${LOG:-} ]] && echo "$line" >>"$LOG"; return 0; }
stage() {
  local now; now=$(date +%s)
  [[ -n $STAGE_NAME ]] && log "STAGE-END   $STAGE_NAME $((now-STAGE_T))s"
  STAGE_NAME=$1; STAGE_T=$now
  [[ $1 == finish ]] || log "STAGE-START $1"
}
as_owner() { runuser -u "$OWNER" -- env HOME="$OWNER_HOME" PATH="$NODE_BIN:$VENV_BIN:$PATH" KUBECONFIG="$KUBECONFIG" "$@"; }
json() { python3 -c "import json,sys; d=json.load(sys.stdin); print(eval(sys.argv[1]))" "$1"; }

# ---------------------------------------------------------------- preflight
stage preflight
[[ -d $GNB_DIR ]] || die "--gnb-artifact-dir is required and must exist"
[[ -f $TM_ARCHIVE ]] || die "--traffic-manager-archive is required and must exist"
[[ -f $WEB_CREDS ]] || die "--webconsole-credentials is required (JSON with username/password)"
python3 - "$WEB_CREDS" <<'PY' || die "WebConsole credentials file must hold nonempty username and password"
import json,sys; d=json.load(open(sys.argv[1]))
assert isinstance(d,dict) and all(isinstance(d.get(k),str) and d[k] for k in ('username','password'))
PY
# Archive name in an image directory; dynamic PCC selects the opt-in AMF/PCF pair.
nf_tar() { if (( ENABLE_PCC )) && [[ $1 == amf || $1 == pcf ]]; then echo "managed-$1.tar"; else echo "$1.tar"; fi; }
AMF_OVERRIDE=${NF[amf]:-}   # only a named AMF may be the N1 build when PCC is off
for nf in amf ausf smf udm udr pcf nrf nssf upf; do
  NF[$nf]=${NF[$nf]:-$NF_DIR/$(nf_tar "$nf")}
  [[ -f ${NF[$nf]} ]] || die "$nf image archive not found: ${NF[$nf]} (run make image-nf)"
done
[[ -x $NODE_BIN/node && -x $NODE_BIN/npm ]] || die "Linux node/npm not found (use --node-bin-dir; Windows executables are unsupported)"
"$NODE_BIN/node" -e 'const [a,b]=process.versions.node.split(".").map(Number);process.exit(a>22||(a===22&&b>=12)?0:1)' \
  || die "node 22.12+ required, found $("$NODE_BIN/node" -v)"
[[ -x $PY ]] || die "project Python not found: $PY (see README: Install dependencies)"
[[ -f $REPO/.env ]] || die ".env missing (copy .env.example and set OPENAI_API_KEY)"
grep -Eq '^OPENAI_API_KEY=.+' "$REPO/.env" && ! grep -Eq '^OPENAI_API_KEY=(REPLACE_|$)' "$REPO/.env" \
  || die "OPENAI_API_KEY is not set in .env"
[[ -d $REPO/frontend/node_modules ]] || die "frontend dependencies missing (cd frontend && npm ci)"
kubectl get nodes >/dev/null 2>&1 || die "kubectl cannot reach the cluster with $KUBECONFIG"
for port in "$FRONTEND_PORT" "$BACKEND_PORT"; do
  ! ss -ltnH "sport = :$port" | grep -q . || die "port $port is already in use (stop the previous deployment first)"
done
if kubectl get ns free5gc-onprem >/dev/null 2>&1; then
  die "namespace free5gc-onprem already exists; tear the previous deployment down first (scripts/destroy.sh)"
fi

WORK=$(as_owner mktemp -d -p "$OWNER_HOME" cityverse-20ue.XXXXXXXX)
STATE=$(mktemp -d /var/lib/cityverse-20ue-XXXXXXXX)
LOG="$WORK/setup.log"; as_owner touch "$LOG"
log "repo=$REPO owner=$OWNER WORK=$WORK STATE=$STATE"
CONTEXT=$(kubectl config current-context)
NODE=$(kubectl --context "$CONTEXT" get nodes -o json | python3 -c \
  'import json,sys; node, = json.load(sys.stdin)["items"]; print(node["metadata"]["labels"]["kubernetes.io/hostname"])')
log "context=$CONTEXT node=$NODE"
# Use the published pod-side OTLP listener. Docker isolates its internal container IP from other bridges.
if [[ -z $NF_OTLP ]]; then
  obs_ip=$(docker --host unix:///var/run/docker.sock inspect --type container \
    -f '{{if and .State.Running (eq (index .Config.Labels "cityverse.stack") "observability")}}{{range index .NetworkSettings.Ports "4318/tcp"}}{{if ne .HostIp "127.0.0.1"}}{{.HostIp}}{{end}}{{end}}{{end}}' \
    cityverse-observability 2>/dev/null || true)
  if [[ -n $obs_ip ]]; then NF_OTLP=http://$obs_ip:4318; log "NF OTLP endpoint (local observability): $NF_OTLP"; fi
fi
[[ -n $NF_OTLP ]] || log "No pod OTLP endpoint. NF export is off. Use --nf-otlp-endpoint or make observability-up with OBS_POD_BRIDGE."
cat >"$WORK/run.env" <<EOF
export WORK=$WORK STATE=$STATE CONTEXT=$CONTEXT NODE=$NODE
export CITYVERSE_PYTHON=$PY KUBECONFIG=$KUBECONFIG
EOF
chown "$OWNER" "$WORK/run.env"

source scripts/onprem/init-city.sh
init_city_infrastructure

# ---------------------------------------------------------------- launcher
stage launcher
env -u CITYVERSE_CITY_INPUTS_FILE ONPREM_PYTHON="$PY" PATH="$NODE_BIN:$VENV_BIN:$PATH" bash -c '
  set -e
  source "$1/operator.env"
  bash scripts/setup.sh --check --env-file .env --native-environment "$1/environment.json" --deep
  bash scripts/setup.sh --start --native-environment "$1/environment.json" \
    --state-file "$1/runtime.json" --readiness-timeout 420
' bash "$STATE" >>"$LOG" 2>&1 || die "launcher failed (see $LOG and $STATE/logs/)"

# ---------------------------------------------------------------- bootstrap + subscribers
stage bootstrap
deadline=$(( $(date +%s) + TIMEOUT_MIN*60 ))
status_file="$WORK/bootstrap-status.json"
post_bootstrap() {
  local reply=$1
  shift
  curl --fail-with-body -sS --max-time 20 -o "$reply" -X POST "$@" "$API/api/city/start-bootstrap" ||
    die "bootstrap POST failed (see $reply)"
}
wait_status() {
  local phase=$1 state
  while (( $(date +%s) < deadline )); do
    if curl -fsS --max-time 10 -o "$status_file" "$API/api/city/bootstrap-status"; then
      state=$(json "d['state']" <"$status_file") || die "invalid bootstrap status"
      [[ $state != failed && $state != blocked ]] || die "bootstrap $state: $(json "d['message']" <"$status_file") (see $status_file)"
      if [[ $phase == webconsole ]]; then
        [[ $(json "d['webConsoleReady']" <"$status_file") != True ]] || return 0
      elif [[ $phase == infrastructure ]]; then
        [[ $(json "d['infrastructureReady']" <"$status_file") != True ]] || return 0
      elif [[ $state == ready ]]; then
        return 0
      fi
    fi
    sleep "$INTERVAL"
  done
  die "$phase timed out (see $status_file)"
}

post_bootstrap "$WORK/bootstrap-post.json"
wait_status webconsole
env KUBECONFIG="$KUBECONFIG" CITYVERSE_ONPREM_WEBCONSOLE_CREDENTIALS_FILE="$WEB_CREDS" \
  "$PY" -m backend.onprem.operations.provisioning.subscribers \
  --commissioned-environment "$STATE/environment.json" --apply \
  >"$WORK/subscribers.out" 2>&1 &
subs_pid=$!
trap 'if [[ -n ${subs_pid:-} ]]; then kill "$subs_pid" 2>/dev/null || true; wait "$subs_pid" 2>/dev/null || true; fi' EXIT
wait_status infrastructure
wait "$subs_pid" || die "subscriber provisioning failed (see $WORK/subscribers.out)"
subs_pid=''
log "infrastructure and subscribers ready"
stage registration
payload=$(python3 -c '
import json, sys
rows = json.load(sys.stdin)["perUe"]
ids = [r["ueId"] for r in rows]
if len(set(ids)) != 20 or len(ids) != 20:
    sys.exit("Expected the 20-UE reference roster")
print(json.dumps({"ueIds": ids}))
' <"$status_file") || die "invalid UE roster"
post_bootstrap "$WORK/registration-post.json" -H 'Content-Type: application/json' --data-binary "$payload"
wait_status registration

# ---------------------------------------------------------------- done
stage finish
chown -R "$OWNER" "$WORK"
total=$(( $(date +%s) - T0 ))
log "READY: 20-UE city registered in $((total/60))m$((total%60))s"
log "Frontend: http://127.0.0.1:$FRONTEND_PORT   Backend: $API"
log "Run variables: source $WORK/run.env   Stage timings: grep STAGE- $LOG"
log "Stop and remove: sudo bash scripts/destroy.sh --state-dir $STATE"
