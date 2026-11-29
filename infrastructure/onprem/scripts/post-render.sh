#!/usr/bin/env bash
set -euo pipefail
# Pinned official AMF has no strategy value; a fixed N2 IP needs Recreate.
chart_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
namespace=${CITYVERSE_NAMESPACE:-free5gc-onprem}
[[ $namespace =~ ^[a-z0-9]([-a-z0-9]*[a-z0-9])?$ && ${#namespace} -le 63 ]] || exit 2
stage=$(mktemp -d -t cityverse-helm.XXXXXXXX)
cleanup() { [[ $stage == /tmp/cityverse-helm.* && -d $stage ]] && rm -rf -- "$stage"; }
trap cleanup EXIT
cat > "$stage/resources.yaml"
cp "$chart_root/patches/"*.yaml "$stage/"
printf '\nnamespace: %s\n' "$namespace" >> "$stage/kustomization.yaml"
kubectl kustomize "$stage" | python3 "$chart_root/scripts/rendering/normalize-node-selectors.py" > "$stage/normalized.yaml"
# The same gate runs on direct helm install/upgrade, not only render.sh. Emit
# no manifest until the complete normalized dependency output passes admission.
gate_args=()
if [[ ${CITYVERSE_OFFLINE_PREVIEW:-0} != 1 ]]; then
  gate_args+=(--require-deployable)
fi
python3 "$chart_root/scripts/validate-virtual-sites.py" "$stage/normalized.yaml" "${gate_args[@]}" >&2
if [[ ${CITYVERSE_OFFLINE_PREVIEW:-0} == 1 && -z ${CITYVERSE_CITY_INPUTS_FILE:-} ]]; then
  printf 'cityAuthorityStatus=offline-preview; live capability checks not requested\n' >&2
fi
cat "$stage/normalized.yaml"
