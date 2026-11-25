#!/usr/bin/env bash
# Single-node host links for the rendered chart's Multus ipvlan NADs.
# Counterpart of remove-host-network.sh: it only creates names that script
# removes (cv-n2, cv-n4, cv-n3-<slice>, cv-n6-<slice> dummy parents and
# cv-gw-<slice> ipvlan gateways, slice in embb|urllc|mmtc|v2x).
# Default is a read-only plan; --apply is required to change the host.
# Physical deployments provision real VLANs and must not use this script.
set -euo pipefail

usage() {
  cat >&2 <<'EOF'
Usage: sudo create-host-network.sh [--slices embb[,urllc,mmtc,v2x]] [--enable-ip-forward] [--apply]

  --slices             Slices whose N3/N6 parents and N6 gateway are created.
                       Default: embb (the shared-UPF profile). cv-n2 and cv-n4
                       are always created. Must match `networks:` in the
                       rendered values-01.yaml.
  --enable-ip-forward  Also set net.ipv4.ip_forward=1 (runtime only, global).
  --apply              Create the links. Without it nothing is changed.
EOF
}

slices=embb apply=false enable_forward=false
while [[ $# -gt 0 ]]; do
  case "$1" in
    --slices) slices=${2:?}; shift 2 ;;
    --enable-ip-forward) enable_forward=true; shift ;;
    --apply) apply=true; shift ;;
    -h|--help) usage; exit 0 ;;
    *) usage; exit 2 ;;
  esac
done

declare -A octet=([embb]=61 [urllc]=62 [mmtc]=63 [v2x]=64)
IFS=, read -r -a slice_list <<<"$slices"
[[ ${#slice_list[@]} -gt 0 ]] || { usage; exit 2; }
for s in "${slice_list[@]}"; do
  [[ -n ${octet[$s]:-} ]] || { printf 'Unknown slice: %s\n' "$s" >&2; exit 2; }
done

parents=(cv-n2 cv-n4)
for s in "${slice_list[@]}"; do parents+=("cv-n3-$s" "cv-n6-$s"); done

link_exists() { ip link show "$1" >/dev/null 2>&1; }
link_kind() { ip -d -o link show "$1" | grep -oE ' (dummy|ipvlan) ' | head -n 1 | tr -d ' '; }

if $apply; then
  [[ $EUID == 0 ]] || { printf 'Root is required with --apply\n' >&2; exit 2; }
  [[ -d /sys/module/gtp5g && -d /sys/module/sctp ]] || {
    printf 'Load compatible gtp5g and SCTP modules first\n' >&2; exit 1; }
fi
command -v ip >/dev/null || { printf 'ip (iproute2) is required\n' >&2; exit 1; }

# Verification pass: refuse anything that is not the expected kind of link.
plan=()
for p in "${parents[@]}"; do
  if link_exists "$p"; then
    [[ $(link_kind "$p") == dummy ]] || { printf 'Refuse a non-dummy parent: %s\n' "$p" >&2; exit 1; }
    plan+=("keep    dummy  $p")
  else
    plan+=("create  dummy  $p")
  fi
done
for s in "${slice_list[@]}"; do
  gw=cv-gw-$s parent=cv-n6-$s addr=172.22.${octet[$s]}.1/24
  if link_exists "$gw"; then
    [[ $(link_kind "$gw") == ipvlan ]] || { printf 'Refuse a non-ipvlan gateway: %s\n' "$gw" >&2; exit 1; }
    ip -o link show "$gw" | grep -q "$gw@$parent:" || {
      printf 'Gateway %s is not attached to %s\n' "$gw" "$parent" >&2; exit 1; }
    plan+=("keep    ipvlan $gw ($addr)")
  else
    plan+=("create  ipvlan $gw on $parent ($addr)")
  fi
done
printf '%s\n' "${plan[@]}"

forward=$(sysctl -n net.ipv4.ip_forward 2>/dev/null || echo unknown)
if [[ $forward != 1 ]]; then
  if $enable_forward; then plan_forward="set net.ipv4.ip_forward=1"; else
    printf 'Note: net.ipv4.ip_forward=%s; N6 traffic leaving the host needs 1 (use --enable-ip-forward or set it yourself)\n' "$forward"
  fi
fi

if ! $apply; then
  printf 'Read-only plan; add --apply to create the links.\n'
  exit 0
fi

for p in "${parents[@]}"; do
  link_exists "$p" || ip link add "$p" type dummy
  ip link set "$p" up
done
for s in "${slice_list[@]}"; do
  gw=cv-gw-$s
  link_exists "$gw" || ip link add link "cv-n6-$s" name "$gw" type ipvlan mode l2
  ip addr replace "172.22.${octet[$s]}.1/24" dev "$gw"
  ip link set "$gw" up
done
if [[ -n ${plan_forward:-} ]]; then sysctl -w net.ipv4.ip_forward=1; fi
printf 'Created project host links. They do not survive a reboot; rerun this script after boot.\n'
