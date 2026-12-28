#!/usr/bin/env bash
# Setup sources this stage with its validated paths, state and logging functions.

init_city_infrastructure() {
  local cmd answer
  local -a imports commission pcf=() amf=()
  # ---------------------------------------------------------------- images
  stage images
  if [[ -n $SMF_ARCHIVE ]]; then
    install -o "$OWNER" -m 600 "$SMF_ARCHIVE" "$WORK/managed-smf.tar"
  else
    docker build --platform linux/amd64 --provenance=false -t cityverse/smf:v4.3.1-pcc backend/onprem/images/smf-image >>"$LOG" 2>&1 \
      || die "managed SMF build failed (see $LOG)"
    docker save -o "$WORK/managed-smf.tar" cityverse/smf:v4.3.1-pcc
    chown "$OWNER" "$WORK/managed-smf.tar"
  fi
  # Opt-in only: without --pcf-archive the stock PCF stays selected.
  if [[ -n $PCF_ARCHIVE ]]; then
    install -o "$OWNER" -m 600 "$PCF_ARCHIVE" "$WORK/managed-pcf.tar"
    pcf=(--managed-pcf-archive "$WORK/managed-pcf.tar")
  fi
  if [[ -n $AMF_ARCHIVE ]]; then
    install -o "$OWNER" -m 600 "$AMF_ARCHIVE" "$WORK/managed-amf.tar"
    amf=(--managed-amf-archive "$WORK/managed-amf.tar")
  fi
  as_owner "$PY" infrastructure/onprem/scripts/build-images.py values \
    --native-pair-dir "$GNB_DIR" --require-serving-cell-identity \
    --managed-smf-archive "$WORK/managed-smf.tar" "${pcf[@]}" "${amf[@]}" \
    --traffic-manager-archive "$TM_ARCHIVE" \
    --hostname "$NODE" --output "$WORK/values.yaml" >"$WORK/build-images.out" 2>&1 \
    || { cat "$WORK/build-images.out" >&2; die "image values generation failed"; }
  # Run exactly the import commands the image tool printed (README: "Run the image tool's printed import ...").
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

  # ---------------------------------------------------------------- commission
  stage commission
  commission=("$PY" -m backend.onprem.operations.deployment.commission_city
    --city-inputs "$WORK/city/city-inputs.json" --commission-template "$WORK/city/commission-template.json"
    --chart "$WORK/render/cityverse-onprem-0.2.0.tgz" --state-dir "$STATE"
    --kubeconfig "$KUBECONFIG" --node "$NODE" --credentials "$CITY/commission/credential-groups.json"
    --gnb-artifact "$GNB_DIR")
  "${commission[@]}" >"$WORK/commission-plan.out" 2>&1 || { cat "$WORK/commission-plan.out" >&2; die "commission plan failed"; }
  chown "$OWNER" "$WORK/commission-plan.out"
  if [[ $ASSUME_YES -ne 1 ]]; then
    cat "$WORK/commission-plan.out"
    read -r -p "Apply this commissioning plan? [y/N] " answer </dev/tty
    [[ $answer == [yY] ]] || die "commissioning not approved"
  fi
  "${commission[@]}" --apply >>"$LOG" 2>&1 || die "commission apply failed (see $LOG)"
}
