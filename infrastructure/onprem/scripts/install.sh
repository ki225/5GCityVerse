#!/usr/bin/env bash
# Install a rendered CityVerse network: native prerequisites -> server dry-run
# -> helm upgrade --install -> namespace label -> wait for Ready.
# Consumes the output directory of render.sh. Default is a read-only plan;
# --apply is required to change the cluster, and needs root (sudo).
# The post-renderer's deployability gate is never bypassed: an offline-preview
# render that is not deployable fails at the helm step by design.
set -euo pipefail

usage() {
  cat >&2 <<'EOF'
Usage: sudo install.sh --render-dir DIR --kubeconfig FILE [--context NAME] [--node NAME]
                       [--python PATH] [--state-directory DIR]
                       [--ue-credentials-source FILE] [--callback-pcf-ip IP]
                       [--wait-timeout SECONDS] [--apply]

  --render-dir   Output directory of render.sh (render-settings.yaml, runtime.yaml,
                 values-NN.yaml, cityverse-onprem-*.tgz).
  --kubeconfig   Absolute path to the cluster kubeconfig (kubeadm: /etc/kubernetes/admin.conf).
  --context      Kubernetes context. Default: the kubeconfig's current context.
  --node         Node name for native prerequisites. Default: this host's name.
  --python       Python with backend/onprem/operations/deployment/requirements.txt installed. Default: python3
                 (or $CITYVERSE_PYTHON).
  --state-directory       Private native state (default /var/lib/cityverse/operator-native).
  --ue-credentials-source / --callback-pcf-ip   Passed through to native_runtime.
  --wait-timeout Seconds to wait for all pods to be Ready (default 300).
  --apply        Execute. Without it only the plan is printed and inputs are checked.
EOF
}

render_dir='' kubeconfig='' context='' node='' python=${CITYVERSE_PYTHON:-python3}
state_dir=/var/lib/cityverse/operator-native ue_source='' pcf_ip='' wait_timeout=300 apply=false
while [[ $# -gt 0 ]]; do
  case "$1" in
    --render-dir) render_dir=${2:?}; shift 2 ;;
    --kubeconfig) kubeconfig=${2:?}; shift 2 ;;
    --context) context=${2:?}; shift 2 ;;
    --node) node=${2:?}; shift 2 ;;
    --python) python=${2:?}; shift 2 ;;
    --state-directory) state_dir=${2:?}; shift 2 ;;
    --ue-credentials-source) ue_source=${2:?}; shift 2 ;;
    --callback-pcf-ip) pcf_ip=${2:?}; shift 2 ;;
    --wait-timeout) wait_timeout=${2:?}; shift 2 ;;
    --apply) apply=true; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage; exit 2 ;;
  esac
done

chart_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
repo_root=$(cd -- "$chart_root/../.." && pwd)
die() { printf 'install.sh: %s\n' "$*" >&2; exit "${2:-1}"; }

[[ -n $render_dir && -n $kubeconfig ]] || { usage; exit 2; }
[[ $wait_timeout =~ ^[0-9]+$ ]] || die '--wait-timeout must be a number of seconds' 2
[[ $kubeconfig == /* && -f $kubeconfig ]] || die "kubeconfig must be an absolute path to a file: $kubeconfig" 2
render_dir=$(cd -- "$render_dir" 2>/dev/null && pwd) || die "render directory not found: $render_dir" 2

# --- Inputs from render.sh -------------------------------------------------
settings=$render_dir/render-settings.yaml
[[ -f $settings && -f $render_dir/runtime.yaml ]] || die "not a render.sh output directory: $render_dir" 2
release=$(awk '$1 == "release:" {print $2}' "$settings")
namespace=$(awk '$1 == "namespace:" {print $2}' "$settings")
[[ $release =~ ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$ ]] || die "invalid release in render-settings.yaml: '$release'" 2
[[ $namespace =~ ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$ && ${#namespace} -le 63 ]] \
  || die "invalid namespace in render-settings.yaml: '$namespace'" 2

shopt -s nullglob
charts=("$render_dir"/cityverse-onprem-*.tgz)
[[ ${#charts[@]} -eq 1 ]] || die "expected exactly one cityverse-onprem-*.tgz in $render_dir, found ${#charts[@]}" 2
chart=${charts[0]}
mapfile -t values < <(printf '%s\n' "$render_dir"/values-[0-9]*.yaml | sort -V)
[[ ${#values[@]} -gt 0 && -f ${values[0]} ]] || die "no values-NN.yaml in $render_dir" 2
shopt -u nullglob
bootstrap_values=$state_dir/bootstrap-values.json

# Host links named by the rendered networks must exist before pods attach.
missing=()
if [[ -f $render_dir/effective-values.yaml ]] && command -v ip >/dev/null; then
  while read -r link; do
    ip link show "$link" >/dev/null 2>&1 || missing+=("$link")
  done < <(grep -ohE 'cv-n[0-9]+(-[a-z0-9]+)?' "$render_dir/effective-values.yaml" | sort -u)
fi

# --- Command construction ---------------------------------------------------
kube=(--kubeconfig "$kubeconfig")
[[ -z $context ]] || kube+=(--context "$context")
kctl=(kubectl "${kube[@]}")
hkube=(--kubeconfig "$kubeconfig")
[[ -z $context ]] || hkube+=(--kube-context "$context")

native=("$python" -m backend.onprem.operations.deployment.native_runtime
        --kubeconfig "$kubeconfig" --state-directory "$state_dir" --namespace "$namespace" --apply)
[[ -z $context ]] || native+=(--context "$context")
[[ -z $node ]] || native+=(--node "$node")
[[ -z $ue_source ]] || native+=(--ue-credentials-source "$ue_source")
[[ -z $pcf_ip ]] || native+=(--callback-pcf-ip "$pcf_ip")

helm_cmd=(helm upgrade --install "$release" "$chart" "${hkube[@]}" -n "$namespace" --create-namespace)
for v in "${values[@]}"; do helm_cmd+=(-f "$v"); done
helm_cmd+=(-f "$bootstrap_values" --post-renderer "$chart_root/scripts/post-render.sh")

steps=(
  "1/5 native prerequisites|native"
  "2/5 server-side dry run|dryrun"
  "3/5 helm upgrade --install|helm"
  "4/5 label namespace|label"
  "5/5 wait for pods Ready|wait"
)
run_step() {
  case "$1" in
    native) (cd "$repo_root" && "${native[@]}") ;;
    dryrun) "${kctl[@]}" -n "$namespace" apply --dry-run=server -f "$render_dir/runtime.yaml" ;;
    helm) CITYVERSE_NAMESPACE=$namespace "${helm_cmd[@]}" ;;
    label) "${kctl[@]}" label namespace "$namespace" cityverse.io/platform=kubeadm --overwrite ;;
    wait) "${kctl[@]}" -n "$namespace" wait --for=condition=Ready pod --all "--timeout=${wait_timeout}s" ;;
  esac
}
show_step() {
  case "$1" in
    native) printf '  (cd %q && ' "$repo_root"; printf '%q ' "${native[@]}"; printf ')\n' ;;
    dryrun) printf '  '; printf '%q ' "${kctl[@]}" -n "$namespace" apply --dry-run=server -f "$render_dir/runtime.yaml"; printf '\n' ;;
    helm) printf '  CITYVERSE_NAMESPACE=%q ' "$namespace"; printf '%q ' "${helm_cmd[@]}"; printf '\n' ;;
    label) printf '  '; printf '%q ' "${kctl[@]}" label namespace "$namespace" cityverse.io/platform=kubeadm --overwrite; printf '\n' ;;
    wait) printf '  '; printf '%q ' "${kctl[@]}" -n "$namespace" wait --for=condition=Ready pod --all "--timeout=${wait_timeout}s"; printf '\n' ;;
  esac
}

printf 'Release %s, namespace %s\nChart %s\nValues order: %s, then %s\n' \
  "$release" "$namespace" "$chart" "${values[*]##*/}" "$bootstrap_values"
if [[ ${#missing[@]} -gt 0 ]]; then
  printf 'Missing host links named by the render: %s\n  create them with: sudo bash %s/create-host-network.sh --apply\n' \
    "${missing[*]}" "$chart_root/scripts"
fi

if ! $apply; then
  for s in "${steps[@]}"; do printf '%s\n' "${s%%|*}"; show_step "${s##*|}"; done
  printf 'Read-only plan; add --apply (as root) to execute. Step 1 creates %s on first run.\n' "$bootstrap_values"
  exit 0
fi

# --- Apply ------------------------------------------------------------------
[[ $(id -u) == 0 ]] || die 'root is required with --apply (run with sudo)' 2
[[ ${#missing[@]} -eq 0 ]] || die "create the missing host links first: ${missing[*]}" 1
for tool in kubectl helm "$python"; do
  command -v "$tool" >/dev/null || die "required tool not found: $tool" 1
done
# The post-renderer must enforce its deployability gate on a real install.
unset CITYVERSE_OFFLINE_PREVIEW

for s in "${steps[@]}"; do
  printf '== %s\n' "${s%%|*}"
  run_step "${s##*|}" || die "step failed: ${s%%|*} (nothing after it was run; rerun is safe)" 1
done
printf 'Installed %s in %s. Next: GET /api/city/bootstrap-status must report state: ready after the backend starts.\n' "$release" "$namespace"
