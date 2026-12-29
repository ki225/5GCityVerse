#!/usr/bin/env bash
# Stop and remove a deployment created by setup.sh:
# check active round -> stop launcher -> decommission plan -> apply -> verify cleanup.
#
#   ./scripts/destroy.sh [--yes] [--state-dir /var/lib/cityverse-20ue-XXXXXXXX]
# Without --state-dir it removes the newest deployment state under /var/lib.
#
# By default it refuses while a scenario round is active: end it in the UI first so its
# traffic and application release is verified. --allow-active-round skips that check
# (decommission then removes the round's workloads together with the namespace).
set -euo pipefail
umask 077
usage() { sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'; exit "${1:-2}"; }
# Re-run through sudo before parsing, so the loop below does not shift the arguments away first
if [[ ${1:-} == --help || ${1:-} == -h ]]; then usage 0; fi
if [[ $EUID -ne 0 ]]; then exec sudo -- bash "$0" "$@"; fi

STATE='' PY='' KUBECONFIG_PATH=/etc/kubernetes/admin.conf ASSUME_YES=0 ALLOW_ACTIVE=0 BACKEND_PORT=8000 FRONTEND_PORT=5173
while [[ $# -gt 0 ]]; do
  case $1 in
    --state-dir) STATE=$2; shift 2;;
    --python) PY=$2; shift 2;;
    --kubeconfig) KUBECONFIG_PATH=$2; shift 2;;
    --allow-active-round) ALLOW_ACTIVE=1; shift;;
    --yes) ASSUME_YES=1; shift;;
    -h|--help) usage 0;;
    *) echo "Unknown option: $1" >&2; usage;;
  esac
done
die() { printf '\n[destroy] FAILED: %s\n' "$*" >&2; exit 1; }
log() { echo "$(date '+%F %T') $*"; }
if [[ -z $STATE ]]; then
  STATE=$(ls -dt /var/lib/cityverse-20ue-*/ 2>/dev/null | head -n1 || true)
  STATE=${STATE%/}
  [[ -n $STATE ]] || die "no deployment state found under /var/lib; pass --state-dir"
  log "using newest state directory $STATE"
fi
[[ -d $STATE && -f $STATE/namespace.json ]] || die "--state-dir must be the deployment's private state directory"
OWNER=${SUDO_USER:-}
OWNER_HOME=$(getent passwd "${OWNER:-root}" | cut -d: -f6)
PY=${PY:-$OWNER_HOME/.venvs/5gcityverse-onprem/bin/python}
[[ -x $PY ]] || die "project Python not found: $PY"
REPO=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$REPO"
export KUBECONFIG=$KUBECONFIG_PATH
T0=$(date +%s)

# 1. Active round check (only possible while the backend runs).
if current=$(curl -fsS --max-time 20 "http://127.0.0.1:$BACKEND_PORT/api/scenarios/current" 2>/dev/null); then
  active=$(python3 -c 'import json,sys
d=json.load(sys.stdin); s=d.get("stage")
print(d.get("roundId") if s and s not in ("idle","completed","cleaning") else "")' <<<"$current" || true)
  if [[ -n $active ]]; then
    [[ $ALLOW_ACTIVE -eq 1 ]] || die "round $active is still active; end it in the UI (結束這個情境) or pass --allow-active-round"
    log "WARNING: tearing down with active round $active (--allow-active-round)"
  fi
fi

# 2. Stop the launcher with its original state file.
if [[ -f $STATE/runtime.json ]]; then
  log "stopping applications"
  env ONPREM_PYTHON="$PY" bash scripts/stop.sh --state-file "$STATE/runtime.json" \
    || die "launcher stop failed; check $STATE/logs/"
fi

# 3. Decommission: review plan, then apply.
cleanup=("$PY" -m backend.onprem.operations.deployment.decommission_city --state-dir "$STATE" --kubeconfig "$KUBECONFIG")
plan=$("${cleanup[@]}" 2>&1) || { echo "$plan" >&2; die "decommission plan failed"; }
echo "$plan"
if [[ $ASSUME_YES -ne 1 ]]; then
  read -r -p "Apply this cleanup plan? [y/N] " answer </dev/tty
  [[ $answer == [yY] ]] || die "cleanup not approved"
fi
"${cleanup[@]}" --apply || die "decommission apply failed"

# 4. Verify.
fail=0
ns_uid=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["uid"])' "$STATE/namespace.json")
context=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["context"])' "$STATE/ownership.json")
namespaces=$(kubectl --context "$context" get ns -o json) || die "could not verify namespace cleanup"
if python3 -c 'import json,sys
sys.exit(1 if any(n["metadata"]["uid"] == sys.argv[1] for n in json.load(sys.stdin)["items"]) else 0)' "$ns_uid" <<<"$namespaces"; then
  log "check ok: project namespace removed"
else log "CHECK FAIL: namespace uid $ns_uid still exists or could not be verified"; fail=1; fi
if [[ -e $STATE/managed-qos/smf.sock ]]; then log "CHECK FAIL: SMF socket still present"; fail=1; fi
if [[ -f $STATE/links.json ]]; then
  for link in $(python3 -c 'import json,sys; print(" ".join(json.load(open(sys.argv[1]))["links"]))' "$STATE/links.json"); do
    if ip link show "$link" >/dev/null 2>&1; then log "CHECK FAIL: link $link still present"; fail=1; fi
  done
  [[ $fail -eq 1 ]] || log "check ok: project network links removed"
fi
for port in "$FRONTEND_PORT" "$BACKEND_PORT"; do
  if ss -ltnH "sport = :$port" | grep -q .; then log "CHECK FAIL: port $port still listening"; fail=1
  else log "check ok: port $port closed"; fi
done
[[ $fail -eq 0 ]] || die "cleanup verification failed"
log "DONE in $(( $(date +%s) - T0 ))s. Private state kept at $STATE (ownership records, logs, credentials)."
