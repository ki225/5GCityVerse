#!/usr/bin/env bash
# Setup sources this stage with its validated paths, state and logging functions.

init_city_infrastructure() {
  local cmd
  local -a imports
  # ---------------------------------------------------------------- images
  stage images
  if [[ -n $SMF_ARCHIVE ]]; then
    install -o "$OWNER" -m 600 "$SMF_ARCHIVE" "$WORK/managed-smf.tar"
  else
    docker build --platform linux/amd64 -t cityverse/smf:managed-session-qos backend/onprem/images/smf-image >>"$LOG" 2>&1 \
      || die "managed SMF build failed (see $LOG)"
    docker save -o "$WORK/managed-smf.tar" cityverse/smf:managed-session-qos
    chown "$OWNER" "$WORK/managed-smf.tar"
  fi
  as_owner "$PY" infrastructure/onprem/scripts/build-images.py values \
    --pair-dir "$GNB_DIR" --require-serving-cell-identity \
    --managed-smf-archive "$WORK/managed-smf.tar" \
    --traffic-manager-archive "$TM_ARCHIVE" \
    --hostname "$NODE" --output "$WORK/values.yaml" >"$WORK/build-images.out" 2>&1 \
    || { cat "$WORK/build-images.out" >&2; die "image values generation failed"; }
  # Run exactly the import commands the image tool printed.
  mapfile -t imports < <(grep -E '^sudo python3 .*/import-local-image\.py ' "$WORK/build-images.out" | sed 's/^sudo //')
  [[ ${#imports[@]} -gt 0 ]] || die "image tool printed no import commands (see $WORK/build-images.out)"
  for cmd in "${imports[@]}"; do
    log "import: ${cmd##*/import-local-image.py }"
    bash -c "$cmd" >>"$LOG" 2>&1 || die "image import failed: $cmd"
  done

  # ---------------------------------------------------------------- city + render
  stage render
  as_owner "$PY" "$CITY/generate.py" materialize --context "$CONTEXT" --values "$WORK/values.yaml" \
    --output "$WORK/city" >>"$LOG" 2>&1 || die "city materialize failed (see $LOG)"
  as_owner env CITYVERSE_CITY_INPUTS_FILE="$WORK/city/city-inputs.json" \
    bash infrastructure/onprem/scripts/render.sh --city "$WORK/city/city.json" \
    --values "$WORK/values.yaml" --output "$WORK/render" >>"$LOG" 2>&1 || die "render failed (see $LOG)"

  stage commission
  commission_fresh_city
}

commission_fresh_city() (
  local private answer
  local -a commission
  private=$(mktemp -d) || die "cannot create private commissioning directory"
  trap 'rm -f -- "$private/groups.json"; rmdir -- "$private"' EXIT
  "$PY" - "$private/groups.json" <<'PY' || die "cannot initialize subscriber groups"
import json, os, secrets, sys

with os.fdopen(os.open(sys.argv[1], os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as out:
    json.dump([dict(key=secrets.token_hex(16), opc=secrets.token_hex(16)) for _ in range(4)], out)
PY
  commission=("$PY" -m backend.onprem.operations.deployment.commission_city
    --city-inputs "$WORK/city/city-inputs.json" --commission-template "$WORK/city/commission-template.json"
    --chart "$WORK/render/cityverse-onprem-0.2.0.tgz" --state-dir "$STATE"
    --kubeconfig "$KUBECONFIG" --node "$NODE" --credentials "$private/groups.json"
    --gnb-artifact "$GNB_DIR")
  "${commission[@]}" >"$WORK/commission-plan.out" 2>&1 || { cat "$WORK/commission-plan.out" >&2; die "commission plan failed"; }
  chown "$OWNER" "$WORK/commission-plan.out"
  if [[ $ASSUME_YES -ne 1 ]]; then
    cat "$WORK/commission-plan.out"
    read -r -p "Apply this commissioning plan? [y/N] " answer </dev/tty
    [[ $answer == [yY] ]] || die "commissioning not approved"
  fi
  "${commission[@]}" --apply >>"$LOG" 2>&1 || die "commission apply failed (see $LOG)"
)
