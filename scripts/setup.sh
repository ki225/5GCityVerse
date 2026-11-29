#!/usr/bin/env bash
# One-command cold start of the 20-UE reference city, following README.md:
# images -> city/render -> commission -> launcher -> bootstrap + subscribers -> ready.
#
# Run as root from the repository root (one sudo prompt for the whole run):
#   sudo ./scripts/setup.sh [--onprem] \
#     --gnb-artifact-dir DIR --traffic-manager-archive FILE \
#     --webconsole-credentials FILE [--smf-archive FILE] [--yes]
#
# Standalone operations: ./scripts/setup.sh [--onprem] --check|--start [options]
# Use --yes for unattended commissioning. The server brings up core and RAN,
# then returns the UE selection for batched registration. Each batch has a
# stable idempotency key and the final readiness checks cover the entire city.
set -euo pipefail
umask 077

usage() { sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'; exit "${1:-2}"; }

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

NODE_BIN='' GNB_DIR='' TM_ARCHIVE='' WEB_CREDS='' SMF_ARCHIVE='' ASSUME_YES=0
KUBECONFIG_PATH=/etc/kubernetes/admin.conf PY='' TIMEOUT_MIN=240 INTERVAL=60 STALL_LIMIT=20
FRONTEND_PORT=5173 BACKEND_PORT=8000
while [[ $# -gt 0 ]]; do
  case $1 in
    --gnb-artifact-dir) GNB_DIR=$2; shift 2;;
    --traffic-manager-archive) TM_ARCHIVE=$2; shift 2;;
    --webconsole-credentials) WEB_CREDS=$2; shift 2;;
    --smf-archive) SMF_ARCHIVE=$2; shift 2;;          # reuse a verified archive instead of docker build
    --python) PY=$2; shift 2;;
    --node-bin-dir) NODE_BIN=$2; shift 2;;            # Linux node/npm 22.12+; default: newest ~/.nvm install
    --kubeconfig) KUBECONFIG_PATH=$2; shift 2;;
    --timeout-minutes) TIMEOUT_MIN=$2; shift 2;;      # bootstrap + subscriber wall-clock limit
    --retry-interval) INTERVAL=$2; shift 2;;          # seconds between status polls
    --stall-limit) STALL_LIMIT=$2; shift 2;;          # retries without any progress before giving up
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
[[ -n $SMF_ARCHIVE ]] && { [[ -f $SMF_ARCHIVE ]] || die "--smf-archive not found"; }
[[ -n $SMF_ARCHIVE ]] || command -v docker >/dev/null || die "docker is needed to build the managed SMF (or pass --smf-archive)"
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
post_pid='' subs_pid='' posts=0 stall=0 last_progress='' ready_reads=0 blocked_reads=0 BLOCKED_LIMIT=30
post_start() {
  local remaining=$((deadline-$(date +%s)))
  ((remaining > 0)) || die "bootstrap deadline reached"
  posts=$((posts+1)); log "bootstrap: request continuation #$posts"
  curl -sS -X POST -H 'X-CityVerse-Registration-Mode: batch' --max-time "$remaining" -o "$WORK/bootstrap-post-$posts.json" -w '%{http_code}\n' \
    "$API/api/city/start-bootstrap" >>"$LOG" 2>&1 &
  post_pid=$!
}
register_batches() {
  local handoff=$1 payload key code remaining receipt
  local -a payloads
  local batches
  batches=$(python3 -c '
import json, sys
ids = json.load(sys.stdin)["batchUeIds"]
if not isinstance(ids, list) or not ids or not all(isinstance(i, str) and i for i in ids) or len(set(ids)) != len(ids):
    sys.exit("Invalid registration handoff")
for offset in range(0, len(ids), 4):
    print(json.dumps({"ueIds": sorted(ids)[offset:offset+4]}, separators=(",", ":")))
' <<<"$handoff") || die "invalid batch handoff"
  mapfile -t payloads <<<"$batches"
  for payload in "${payloads[@]}"; do
    key=$(printf '%s' "$payload" | sha256sum | cut -d' ' -f1)
    receipt="$WORK/registration-$key.json"
    log "registration: submitting $payload"
    while :; do
      remaining=$((deadline-$(date +%s)))
      ((remaining > 0)) || die "registration deadline reached (receipt $receipt)"
      code=$(curl -sS --max-time "$((remaining < 90 ? remaining : 90))" -o "$receipt" -w '%{http_code}' \
        -H 'Content-Type: application/json' -H "Idempotency-Key: $key" \
        --data-binary "$payload" "$API/api/city/start-bootstrap") || code=000
      case $code in
        200)
          python3 -c '
import json, sys
with open(sys.argv[1]) as f:
    r = json.load(f)
ids = json.loads(sys.argv[2])["ueIds"]
rows = r["perUe"]
sys.exit(0 if r["complete"] is True and sorted(i["ueId"] for i in rows) == ids
         and all(i["state"] == "registered" for i in rows) else 1)
' "$receipt" "$payload" || die "invalid completed registration receipt: $receipt"
          log "registration: verified $payload"
          break ;;
        503) sleep 5 ;; # Backend evidence Retry-After (seconds).
        202|000|502|504) sleep 2 ;; # Same key resumes durable readback after a lost reply.
        *) die "registration returned HTTP $code (see $receipt)" ;;
      esac
    done
  done
}
subs_start() {
  log "subscribers: provisioning (waits for WebConsole)"
  env KUBECONFIG="$KUBECONFIG" CITYVERSE_ONPREM_WEBCONSOLE_CREDENTIALS_FILE="$WEB_CREDS" \
    "$PY" -m backend.onprem.operations.provisioning.subscribers \
    --commissioned-environment "$STATE/environment.json" --wait-for-webconsole 5400 --apply \
    >"$WORK/subscribers.out" 2>&1 &
  subs_pid=$!
}
post_start
subs_start
subs_rc=
batch_handoff=''
while :; do
  if [[ -n $post_pid || -n $batch_handoff ]]; then
    sleep 2  # Checking a local child does not trigger a native census.
  else
    sleep "$INTERVAL"
  fi
  [[ $(date +%s) -lt $deadline ]] || die "bootstrap did not reach ready within $TIMEOUT_MIN minutes"
  if [[ -n $subs_pid && -z $subs_rc ]] && ! kill -0 "$subs_pid" 2>/dev/null; then
    wait "$subs_pid" && subs_rc=0 || subs_rc=$?
    log "subscribers: exit=$subs_rc $(tail -c 400 "$WORK/subscribers.out" | tr '\n' ' ')"
    [[ $subs_rc -eq 0 ]] || die "subscriber provisioning failed (see $WORK/subscribers.out)"
  fi
  if [[ -n $post_pid ]]; then
    kill -0 "$post_pid" 2>/dev/null && continue
    if wait "$post_pid"; then
      post_result=$(cat "$WORK/bootstrap-post-$posts.json")
      reason=$(json "d.get('scheduleReason', '')" <<<"$post_result") || die "invalid bootstrap response"
      post_pid=''
      case $reason in
        registration-batch-ready)
          log "bootstrap: infrastructure ready; server handed off UE registration"
          batch_handoff=$post_result ;;
        explicit-retry-required|unsettled-dispatch|failed-or-unknown-evidence|readback-timeout)
          die "bootstrap paused: $reason (see $WORK/bootstrap-post-$posts.json)" ;;
      esac
    fi
    post_pid=''
  fi
  if [[ -n ${batch_handoff:-} ]]; then
    [[ $subs_rc == 0 ]] || continue
    register_batches "$batch_handoff"
    batch_handoff=''
    post_start  # Finalize adoption with a fresh full-city observation.
    continue
  fi
  status=$(curl -fsS --max-time 180 "$API/api/city/bootstrap-status" || true)
  [[ -n $status ]] || { ready_reads=0; log "bootstrap: status unavailable"; continue; }
  read -r state retry reg exp ready_t total_t gate < <(json \
    "' '.join(str(x) for x in (d.get('state'), d.get('retryable'), d.get('registeredUes'), d.get('expectedUes'),
     sum(t.get('state')=='ready' for t in d.get('targets') or []), len(d.get('targets') or []), d.get('gateReason')))" \
    <<<"$status") || { ready_reads=0; log "bootstrap: unreadable status: ${status:0:200}"; continue; }
  log "bootstrap: state=$state targets=$ready_t/$total_t ues=$reg/$exp gate=$gate retryable=$retry"
  case $(json "d.get('scheduleReason', '')" <<<"$status") in
    explicit-retry-required|unsettled-dispatch|failed-or-unknown-evidence|readback-timeout)
      die "server paused bootstrap: $(json "d.get('scheduleReason')" <<<"$status")" ;;
  esac
  # Readiness must hold on two consecutive reads: a status read can flap to "blocked" while
  # the native evidence fence is unstable (pods still changing), then recover on its own.
  if [[ $state == ready && $exp =~ ^[1-9][0-9]*$ && $reg == "$exp" && $subs_rc == 0 ]]; then
    ready_reads=$((ready_reads+1)); [[ $ready_reads -lt 2 ]] || break
    continue
  fi
  ready_reads=0
  if [[ $state == blocked && $gate == bootstrap-prerequisite-missing ]]; then
    # Observation evidence unavailable. No mutation happened; wait for a stable read.
    blocked_reads=$((blocked_reads+1))
    [[ $blocked_reads -le $BLOCKED_LIMIT ]] || die "status stayed blocked for $BLOCKED_LIMIT reads: $(json "d.get('message')" <<<"$status")"
    continue
  fi
  blocked_reads=0
  [[ $state == starting ]] && continue                                         # server-side operation in progress
  progress="$ready_t/$reg"
  if [[ $progress == "$last_progress" ]]; then stall=$((stall+1)); else stall=0; last_progress=$progress; fi
  [[ $stall -lt $STALL_LIMIT ]] || die "no bootstrap progress after $STALL_LIMIT continuations (state=$state gate=$gate)"
  if [[ $retry == True && $state =~ ^(absent|pending|partial|unknown)$ ]]; then
    post_start
  elif [[ $state == ready ]]; then
    continue   # network ready; waiting for subscriber provisioning to finish
  else
    die "bootstrap stopped and the server does not offer continuation (state=$state gate=$gate): $(json "d.get('message')" <<<"$status")"
  fi
done

# ---------------------------------------------------------------- done
stage finish
chown -R "$OWNER" "$WORK"
total=$(( $(date +%s) - T0 ))
log "READY: 20-UE city registered in $((total/60))m$((total%60))s ($posts bootstrap requests)"
log "Frontend: http://127.0.0.1:$FRONTEND_PORT   Backend: $API"
log "Run variables: source $WORK/run.env   Stage timings: grep STAGE- $LOG"
log "Stop and remove: sudo bash scripts/destroy.sh --state-dir $STATE"
