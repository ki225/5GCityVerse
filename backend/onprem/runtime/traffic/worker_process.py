"""traffic worker responsibilities."""
from backend.onprem.domain.scenarios.batch_contracts import worker_manifest
from backend.onprem.domain.scenarios.batch_contracts import SHARD_CLIENT_CHILD_TIMEOUT_SECONDS, SHARD_SERVER_CHILD_TIMEOUT_SECONDS
import base64
import re
from backend.onprem.domain.intents.policy_errors import PolicyBlocked
from backend.onprem.domain.scenarios.batch_contracts import COMMISSIONING_PROFILE
from backend.onprem.domain.scenarios.batch_contracts import LEGACY_PROFILE
from backend.onprem.domain.scenarios.batch_contracts import SHARD_DURATION_SECONDS
from backend.onprem.domain.scenarios.batch_contracts import SHARD_LAUNCH_INTERVAL_MS
from backend.onprem.domain.scenarios.batch_contracts import SHARD_PROFILE
from backend.onprem.domain.scenarios.batch_contracts import SHARD_SERVER_READINESS_ATTEMPTS
from backend.onprem.domain.scenarios.batch_contracts import _profile
from backend.onprem.domain.scenarios.batch_contracts import _text

WORKER_SCRIPT = r'''#!/usr/bin/env bash
set -Eeuo pipefail
usage() { printf '%s\n' 'Usage: worker server|client|ready|client_ready|release|cancel TOKEN EPOCH BASE64_TSV' >&2; }
[[ $# == 4 ]] || { usage; exit 2; }
role=$1 token=$2 epoch=$3 manifest=$4
[[ $token =~ ^[a-f0-9]{32}$ && $epoch =~ ^[0-9]+$ ]] || exit 2
[[ $role == server || $role == client || $role == ready || $role == client_ready || $role == release || $role == cancel || $role == status ]] || exit 2
directory=/tmp/cityverse-batch-$token
umask 077
start_time() { awk '{print $22}' "/proc/$1/stat" 2>/dev/null; }
live_process() {
  local pid=$1 started=$2 group=${3:-} value tail
  local -a fields
  IFS= read -r value < "/proc/$pid/stat" 2>/dev/null || return 1
  tail=${value##*) }; read -ra fields <<< "$tail"
  [[ ${fields[0]} != Z && ${fields[0]} != X && ${fields[19]} == "$started" &&
     ( -z $group || ${fields[2]} == "$group" ) ]]
}
group_absent() {
  local group=$1 stat_file value tail pgid
  for stat_file in /proc/[0-9]*/stat; do
    IFS= read -r value < "$stat_file" 2>/dev/null || continue
    tail=${value##*) }
    read -r _ _ pgid _ <<< "$tail"
    # Include zombies: an absent supervisor is not descendant-absence proof.
    [[ $pgid != "$group" ]] || return 1
  done
}
validate_audit_manifest() {
  local encoded=$1 decoded key endpoint port ip tun direction rate profile extra index
  decoded=$(printf '%s' "$encoded" | base64 --decode) || return 4
  audit_schema=; declare -gA audit_expected=() audit_flow_ports=() audit_ue_directions=()
  while IFS=$'\t' read -r key endpoint port ip tun direction rate profile extra; do
    [[ -n $key && -z $extra && ! ${audit_expected[$key]+yes} ]] || return 4
    if [[ $profile == audio-1mbps-embb-bidir10s-v2 ]]; then
      [[ -z $audit_schema || $audit_schema == AUDITv1 ]] || return 4
      audit_schema=AUDITv1
      [[ $rate == 4000 && $endpoint == 172.22.61.20 && $ip == 10.101.* ]] || return 4
      case "$key:$direction:$port" in u00-ul:ul:5201|u00-dl:dl:5203|u01-ul:ul:5202|u01-dl:dl:5204) ;; *) return 4;; esac
    elif [[ $profile == round-500-bidir17s-v3 ]]; then
      [[ -z $audit_schema || $audit_schema == AUDITSHARDv1 ]] || return 4
      audit_schema=AUDITSHARDv1
      [[ $key =~ ^u([0-4][0-9])-(ul|dl)$ && $direction == "${key##*-}" &&
         $endpoint =~ ^172\.22\.6[1-4]\.20$ && $port =~ ^[0-9]+$ && $port -ge 5200 && $port -le 6199 &&
         $ip =~ ^10\.10[1-4]\.[0-7]\.[0-9]{1,3}$ && $tun =~ ^(uesimtun|ueTun)[0-9]+$ &&
         $rate =~ ^[1-9][0-9]*$ && ! ${audit_flow_ports[$port]+yes} ]] || return 4
      index=${key:1:2}; audit_ue_directions[$index]+=$direction
    else
      return 4
    fi
    audit_expected[$key]=1; audit_flow_ports[$port]=1
  done <<< "$decoded"
  if [[ $audit_schema == AUDITv1 ]]; then
    (( ${#audit_expected[@]}>=1 && ${#audit_expected[@]}<=4 )) || return 4
  elif [[ $audit_schema == AUDITSHARDv1 ]]; then
    (( ${#audit_expected[@]}>=2 && ${#audit_expected[@]}<=100 && ${#audit_expected[@]}%2==0 )) || return 4
    for index in "${!audit_ue_directions[@]}"; do
      [[ ${audit_ue_directions[$index]} == uldl || ${audit_ue_directions[$index]} == dlul ]] || return 4
    done
    (( ${#audit_ue_directions[@]}*2==${#audit_expected[@]} )) || return 4
  else
    return 4
  fi
}
audit_size_limit() {
  [[ $1 == AUDITSHARDv1 ]] && printf '32768\n' || printf '8192\n'
}
resume_pending_audit() {
  local temporary=$directory/closure.pending mode schema actual_token boot ns extra kind original
  local owner_count=0 child_count=0 first second third limit before after value tail
  local -A found=() groups=() sockets=()
  [[ -f $temporary && ! -L $temporary ]] || return 4
  mode=$(stat -c '%u:%a:%h' "$temporary") || return 4
  [[ $mode == "$EUID:600:1" || $mode == "$EUID:400:1" ]] || return 4
  before=$(sha256sum "$temporary"); before=${before%% *}
  exec 6< "$temporary"
  read -r schema actual_token boot ns extra <&6 || return 4
  read -r kind original extra <&6 || return 4
  [[ ( $schema == AUDITv1 || $schema == AUDITSHARDv1 ) && $actual_token == "$token" && -z $extra &&
     $boot == "$(< /proc/sys/kernel/random/boot_id)" && $ns == "$(readlink /proc/self/ns/net)" &&
     $kind == MANIFEST && $original == "$(< "$directory/manifest")" ]] || return 4
  validate_audit_manifest "$original" || return 4
  [[ $schema == "$audit_schema" ]] || return 4
  limit=$(audit_size_limit "$schema") || return 4
  (( $(wc -c < "$temporary")<=limit )) || return 4
  while read -r kind first second third extra <&6; do
    case $kind in
      OWNER) [[ $first =~ ^[1-9][0-9]*$ && $second =~ ^[1-9][0-9]*$ && -z $third && -z $extra ]] || return 4
        ((owner_count+=1)); [[ $owner_count == 1 && ! -e /proc/$first/stat ]] || return 4;;
      CHILD) [[ ${audit_expected[$first]+yes} && ! ${found[$first]+yes} &&
          $second =~ ^[1-9][0-9]*$ && $third =~ ^[1-9][0-9]*$ && -z $extra &&
          ! ${groups[$second]+yes} ]] || return 4
        found[$first]=1; groups[$second]=1; ((child_count+=1))
        [[ ! -e /proc/$second/stat ]] && group_absent "$second" || return 4;;
      SOCKET) [[ $first =~ ^[1-9][0-9]*$ && -z $second && -z $third && -z $extra &&
          ! ${sockets[$first]+yes} ]] || return 4; sockets[$first]=1;;
      *) return 4;;
    esac
  done
  (( owner_count==1 && child_count==${#audit_expected[@]} )) || return 4
  after=$(sha256sum "$temporary"); after=${after%% *}
  [[ $before == "$after" && ! -L $temporary &&
     $(stat -c '%u:%a:%h' "$temporary") == "$mode" ]] || return 4
  chmod 400 "$temporary" && sync -- "$temporary" || return 4
  ln -- "$temporary" "$directory/closure.identity" && rm -- "$temporary" && sync -- "$directory" || return 4
}
retain_audit() {
  # New v2 tokens only. Legacy cleanup and old closed tokens are unchanged.
  [[ -e $directory/audit-v2 ]] || return 0
  [[ -d $directory && ! -L $directory && ! -L /tmp && ! -L $directory/audit-v2 ]] || return 4
  for command in stat readlink sha256sum sync; do command -v "$command" >/dev/null || return 4; done
  [[ $(stat -c '%u:%a' "$directory") == "$EUID:700" ]] || return 4
  if [[ -e $directory/closure.identity ]]; then
    [[ -f $directory/closure.identity && ! -L $directory/closure.identity &&
       $(stat -c '%u:%a:%h' "$directory/closure.identity") == "$EUID:400:1" ]] || return 4
    exec 7< "$directory/closure.identity"
    read -r schema actual_token boot ns extra <&7 || return 4
    read -r kind original extra <&7 || return 4
    [[ ( $schema == AUDITv1 || $schema == AUDITSHARDv1 ) && $actual_token == "$token" && -z $extra &&
       $boot == "$(< /proc/sys/kernel/random/boot_id)" && $ns == "$(readlink /proc/self/ns/net)" &&
       $kind == MANIFEST && $original == "$(< "$directory/manifest")" ]] || return 4
    validate_audit_manifest "$original" || return 4
    [[ $schema == "$audit_schema" ]] || return 4
    return 0
  fi
  for name in manifest owner children keys ready; do
    [[ -f $directory/$name && ! -L $directory/$name ]] || return 4
  done
  validate_audit_manifest "$(< "$directory/manifest")" || return 4
  if [[ -e $directory/closure.pending || -L $directory/closure.pending ]]; then
    resume_pending_audit
    return $?
  fi
  expected_keys=$(printf '%s' "$(< "$directory/manifest")" | base64 --decode | awk -F '\t' '{print $1}') || return 4
  [[ "$(< "$directory/keys")" == "$expected_keys" ]] || return 4
  local owner started extra key pid child_start value tail group link inode boot ns
  local -a fields
  local -A groups=() sockets=() seen=()
  read -r owner started extra < "$directory/owner"
  [[ $owner =~ ^[1-9][0-9]*$ && $started =~ ^[1-9][0-9]*$ && -z $extra ]] || return 4
  local body="OWNER $owner $started" count=0
  while read -r key pid child_start extra; do
    [[ ${audit_expected[$key]+yes} && $pid =~ ^[1-9][0-9]*$ && $child_start =~ ^[1-9][0-9]*$ && -z $extra && ! ${seen[$key]+yes} ]] || return 4
    seen[$key]=1; groups[$pid]=1; ((count+=1))
    body+=$'\n'"CHILD $key $pid $child_start"
  done < "$directory/children"
  (( count==${#audit_expected[@]} && count==$(wc -l < "$directory/keys") )) || return 4
  for path in /proc/[0-9]*/stat; do
    IFS= read -r value < "$path" 2>/dev/null || { [[ ! -e $path ]] && continue; return 4; }
    tail=${value##*) };read -ra fields <<< "$tail";group=${fields[2]}
    pid=${path#/proc/};pid=${pid%/stat}
    [[ $pid == "$owner" || ${groups[$group]+yes} ]] || continue
    for fd in /proc/"$pid"/fd/*; do
      [[ -L $fd ]] || continue
      link=$(readlink "$fd") || { [[ ! -L $fd && ! -e $fd ]] && continue; return 4; }
      if [[ $link =~ ^socket:\[([0-9]+)\]$ ]]; then sockets[${BASH_REMATCH[1]}]=1; fi
    done
  done
  IFS= read -r boot < /proc/sys/kernel/random/boot_id
  ns=$(readlink /proc/self/ns/net)
  [[ $boot =~ ^[a-f0-9-]{36}$ && $ns =~ ^net:\[[0-9]+\]$ ]] || return 4
  local temporary=$directory/closure.pending
  [[ ! -e $temporary && ! -L $temporary ]] || return 4
  ( set -o noclobber
    { printf '%s %s %s %s\n' "$audit_schema" "$token" "$boot" "$ns"
      printf 'MANIFEST %s\n' "$(< "$directory/manifest")"
      printf '%s\n' "$body"
      for inode in "${!sockets[@]}"; do printf 'SOCKET %s\n' "$inode"; done
    } > "$temporary"
  ) || return 4
  limit=$(audit_size_limit "$audit_schema") || return 4
  (( $(wc -c < "$temporary")<=limit )) || return 4
  chmod 400 "$temporary" && sync -- "$temporary" || return 4
  ln -- "$temporary" "$directory/closure.identity" && rm -- "$temporary" && sync -- "$directory" || return 4
}
if [[ $role == status ]]; then
  # Pure read-only path: no mkdir/flock/write/signal/cleanup trap or launch.
  for command in stat readlink sha256sum awk; do command -v "$command" >/dev/null || exit 5; done
  [[ ! -L /tmp && -d $directory && ! -L $directory && -d $directory/closed && ! -L $directory/closed &&
     -f $directory/closure.identity && ! -L $directory/closure.identity &&
     $(stat -c '%u:%a' "$directory") == "$EUID:700" &&
     $(stat -c '%u:%a:%h' "$directory/closure.identity") == "$EUID:400:1" ]] || exit 4
  before=$(sha256sum "$directory/closure.identity");before=${before%% *}
  exec 8< "$directory/closure.identity"
  read -r schema actual_token boot ns extra <&8
  [[ ( $schema == AUDITv1 || $schema == AUDITSHARDv1 ) && $actual_token == "$token" && -z $extra &&
     $boot == "$(< /proc/sys/kernel/random/boot_id)" && $ns == "$(readlink /proc/self/ns/net)" ]] || exit 4
  limit=$(audit_size_limit "$schema") || exit 4
  (( $(wc -c < "$directory/closure.identity")<=limit )) || exit 4
  read -r kind original extra <&8
  [[ $kind == MANIFEST && $original == "$manifest" && -z $extra ]] || exit 4
  validate_audit_manifest "$manifest" || exit 4
  [[ $schema == "$audit_schema" ]] || exit 4
  declare -A found=() groups=() sockets=() flow_ports=()
  for port in "${!audit_flow_ports[@]}"; do printf -v hexport '%04X' "$port"; flow_ports[$hexport]=1; done
  owners=0
  while read -r kind first second third extra <&8; do
    case $kind in
      OWNER) [[ $first =~ ^[1-9][0-9]*$ && $second =~ ^[1-9][0-9]*$ && -z $third && -z $extra ]] || exit 4
        ((owners+=1)); [[ ! -e /proc/$first/stat ]] || exit 4;;
      CHILD) [[ ${audit_expected[$first]+yes} && ! ${found[$first]+yes} && $second =~ ^[1-9][0-9]*$ &&
          $third =~ ^[1-9][0-9]*$ && -z $extra && ! ${groups[$second]+yes} ]] || exit 4
        found[$first]=1;groups[$second]=1; [[ ! -e /proc/$second/stat ]] || exit 4;;
      SOCKET) [[ $first =~ ^[1-9][0-9]*$ && -z $second && -z $third && -z $extra && ! ${sockets[$first]+yes} ]] || exit 4
        sockets[$first]=1;;
      *) exit 4;;
    esac
  done
  (( owners==1 && ${#found[@]}==${#audit_expected[@]} )) || exit 4
  for path in /proc/[0-9]*/stat; do
    IFS= read -r value < "$path" 2>/dev/null || { [[ ! -e $path ]] && continue; exit 4; }
    tail=${value##*) };read -ra fields <<< "$tail"
    [[ ${fields[2]} =~ ^[0-9]+$ && ! ${groups[${fields[2]}]+yes} ]] || exit 4
  done
  for netfile in /proc/net/tcp /proc/net/tcp6 /proc/net/udp /proc/net/udp6; do
    [[ -r $netfile ]] || exit 4
    # Full CURRENT tuple space, not a claimed inventory of historical inodes.
    # Local OR remote fixed port covers listener/control/UDP/reverse flows,
    # even after descriptor transfer outside the recorded process group.
    rows=$(cat "$netfile") || exit 4
    header=1; width=8; [[ $netfile != *6 ]] || width=32
    while read -ra fields; do
      if (( header )); then
        [[ ${fields[0]-} == sl && ${fields[1]-} == local_address &&
           ( ${fields[2]-} == rem_address || ${fields[2]-} == remote_address ) && ${fields[3]-} == st ]] || exit 4
        header=0; continue
      fi
      (( ${#fields[@]}>=10 )) || exit 4
      [[ ${fields[0]} =~ ^[0-9]+:$ && ${fields[1]} =~ ^[A-F0-9]+:[A-F0-9]{4}$ &&
         ${fields[2]} =~ ^[A-F0-9]+:[A-F0-9]{4}$ && ${fields[3]} =~ ^[A-F0-9]{2}$ &&
         ${fields[4]} =~ ^[A-F0-9]{8}:[A-F0-9]{8}$ && ${fields[5]} =~ ^[A-F0-9]{2}:[A-F0-9]+$ &&
         ${fields[6]} =~ ^[A-F0-9]{8}$ && ${fields[7]} =~ ^[0-9]+$ &&
         ${fields[8]} =~ ^[0-9]+$ && ${fields[9]} =~ ^[0-9]+$ ]] || exit 4
      if [[ $netfile == /proc/net/tcp* ]]; then
        [[ ${fields[3]} =~ ^0[1-9ABC]$ ]] || exit 4
      else
        [[ ${fields[3]} == 01 || ${fields[3]} == 07 ]] || exit 4
      fi
      local_ip=${fields[1]%:*};remote_ip=${fields[2]%:*}
      (( ${#local_ip}==width && ${#remote_ip}==width )) || exit 4
      inode=${fields[9]}; [[ ! ${sockets[$inode]+yes} ]] || exit 4
      local_port=${fields[1]##*:};remote_port=${fields[2]##*:}
      if [[ ${flow_ports[$local_port]+yes} || ${flow_ports[$remote_port]+yes} ]]; then
        # Kernel TIME_WAIT has no userspace socket inode. Never exempt UDP,
        # another state, or a TIME_WAIT row with a live inode.
        [[ $netfile == /proc/net/tcp* && ${fields[3]} == 06 && $inode == 0 ]] || exit 4
      fi
    done <<< "$rows"
    (( header==0 )) || exit 4
  done
  # Also reject a retained socket descriptor inherited outside the old group,
  # including non-IP families. An unreadable surviving fd directory is unknown.
  if (( ${#sockets[@]} )); then
    for procdir in /proc/[0-9]*; do
      [[ -d $procdir ]] || continue
      [[ -r $procdir/fd && -x $procdir/fd ]] || { [[ ! -e $procdir ]] && continue; exit 4; }
      for fd in "$procdir"/fd/*; do
        [[ -L $fd ]] || continue
        link=$(readlink "$fd") || { [[ ! -L $fd && ! -e $fd ]] && continue; exit 4; }
        if [[ $link =~ ^socket:\[([0-9]+)\]$ ]]; then
          [[ ! ${sockets[${BASH_REMATCH[1]}]+yes} ]] || exit 4
        fi
      done
    done
  fi
  after=$(sha256sum "$directory/closure.identity");after=${after%% *}
  [[ $before == "$after" && ! -L $directory/closure.identity &&
     $boot == "$(< /proc/sys/kernel/random/boot_id)" && $ns == "$(readlink /proc/self/ns/net)" &&
     $(stat -c '%u:%a:%h' "$directory/closure.identity") == "$EUID:400:1" ]] || exit 4
  printf 'ABSENTv2 %s %s\n' "$token" "$before"
  exit 0
fi
if [[ $role == ready ]]; then
  if [[ -d $directory && ! -L $directory && -f $directory/ready ]]; then printf 'READY\n'; else printf 'PENDING\n'; fi
  exit 0
fi
if [[ $role == client_ready || $role == release ]]; then
  if [[ $role == client_ready && ! -e $directory ]]; then printf 'PENDING\n'; exit 0; fi
  [[ -d $directory && ! -L $directory && ! -e $directory/closed && ! -e $directory/cancelling ]] || exit 4
  exec 9> "$directory/control.lock"
  flock -w 2 9 || exit 4
  [[ ! -e $directory/closed && ! -e $directory/cancelling ]] || exit 4
  [[ -f $directory/manifest && ! -L $directory/manifest && -d $directory/client ]] || { printf 'PENDING\n'; exit 0; }
  [[ $(< "$directory/manifest") == "$manifest" ]] || exit 4
  [[ -f $directory/ready && -f $directory/owner && -f $directory/children && -f $directory/keys ]] || { printf 'PENDING\n'; exit 0; }
  for name in ready owner children keys; do [[ ! -L $directory/$name ]] || exit 4; done
  read -r owner_pid owner_start < "$directory/owner"
  [[ $owner_pid =~ ^[0-9]+$ && $owner_start =~ ^[0-9]+$ ]] && live_process "$owner_pid" "$owner_start" || exit 4
  expected_keys=$(printf '%s' "$manifest" | base64 --decode | awk -F '\t' '{print $1}') || exit 4
  [[ $(< "$directory/keys") == "$expected_keys" ]] || exit 4
  declare -A expected=() seen=() leaders=() armed=()
  while IFS= read -r key; do
    [[ $key =~ ^u[0-4][0-9]-(ul|dl)$ && ! ${expected[$key]+present} ]] || exit 4
    expected[$key]=1
  done <<< "$expected_keys"
  (( ${#expected[@]} >= 1 && ${#expected[@]} <= 100 )) || exit 4
  while read -r key pid started extra; do
    [[ $key =~ ^u[0-4][0-9]-(ul|dl)$ && $pid =~ ^[0-9]+$ && $started =~ ^[0-9]+$ && -z $extra ]] || exit 4
    [[ ${expected[$key]+present} && ! ${seen[$key]+present} && ! ${leaders[$pid]+present} ]] || exit 4
    seen[$key]=1; leaders[$pid]=1
    live_process "$pid" "$started" "$pid" || exit 4
    [[ -f $directory/$key.armed && ! -L $directory/$key.armed ]] || exit 4
    read -r armed_pid armed_start armed_group extra < "$directory/$key.armed"
    [[ $armed_pid =~ ^[0-9]+$ && $armed_start =~ ^[0-9]+$ && $armed_group == "$pid" && -z $extra ]] || exit 4
    [[ ! ${armed[$armed_pid]+present} ]] || exit 4
    armed[$armed_pid]=1
    live_process "$armed_pid" "$armed_start" "$pid" || exit 4
  done < "$directory/children"
  (( ${#seen[@]} == ${#expected[@]} )) || exit 4
  if [[ $role == client_ready ]]; then printf 'READY\n'; exit 0; fi
  now=$(date +%s)
  (( epoch >= now + 2 && epoch <= now + 10 )) || exit 8
  # Atomic one-shot claim. A partial publication remains quarantined, not retried.
  mkdir "$directory/release-claimed" || exit 13
  [[ ! -e $directory/cancelling && ! -e $directory/closed && $(start_time "$owner_pid") == "$owner_start" ]] || exit 4
  printf '%s\n' "$epoch" > "$directory/release-claimed/epoch"
  mv "$directory/release-claimed/epoch" "$directory/release"
  printf 'RELEASED\n'
  exit 0
fi
if [[ $role == cancel ]]; then
  # Atomically reserve even an absent token: a delayed pre-crash exec must
  # never launch after recovery declared this token closed.
  if mkdir "$directory" 2>/dev/null; then
    mkdir "$directory/closed"
    exit 0
  fi
  [[ -d $directory && ! -L $directory ]] || exit 4
  [[ ! -d $directory/closed || -L $directory/closed ]] || exit 0
  exec 9> "$directory/control.lock"
  flock -w 2 9 || exit 4
  mkdir "$directory/cancelling" 2>/dev/null || true
  flock -u 9
  [[ -d $directory && ! -L $directory && -f $directory/owner ]] || exit 4
  read -r owner_pid owner_start < "$directory/owner"
  [[ $owner_pid =~ ^[0-9]+$ && $owner_start =~ ^[0-9]+$ ]] || exit 4
  if [[ -e /proc/$owner_pid/stat && $(start_time "$owner_pid") != "$owner_start" ]]; then exit 4; fi
  if [[ -e /proc/$owner_pid/stat && $(awk '{print $3}' "/proc/$owner_pid/stat") != Z ]]; then
    kill -TERM "$owner_pid"
    for ((attempt=0;attempt<30;attempt++)); do
      [[ ! -d $directory/closed || -L $directory/closed ]] || exit 0
      sleep 0.1
    done
    exit 4
  fi
  # A ready marker certifies that every child PID/start tuple was persisted.
  # A crash before this marker remains quarantined, never guessed clean.
  [[ -f $directory/ready && -f $directory/children && -f $directory/keys ]] || exit 4
  [[ $(wc -l < "$directory/children") == "$(wc -l < "$directory/keys")" ]] || exit 4
  while read -r key pid started; do
    [[ $key =~ ^u[0-4][0-9]-(ul|dl)$ && $pid =~ ^[0-9]+$ && $started =~ ^[0-9]+$ ]] || exit 4
    if [[ -e /proc/$pid/stat ]]; then
      [[ $(start_time "$pid") == "$started" ]] || exit 4
      kill -TERM -- "-$pid" 2>/dev/null || true
    fi
  done < "$directory/children"
  # Completed workers normally have no remaining process groups. A fixed
  # grace sleep then ages valid measurements without helping cleanup. Keep
  # the full TERM grace whenever ANY recorded group still exists, including
  # zombies; the unchanged final PID/start and group checks remain mandatory.
  needs_grace=0
  while read -r key pid started; do
    if ! group_absent "$pid"; then needs_grace=1; break; fi
  done < "$directory/children"
  if (( needs_grace )); then sleep 2.2; fi
  while read -r key pid started; do
    if [[ -e /proc/$pid/stat ]]; then
      [[ $(start_time "$pid") == "$started" ]] || exit 4
      [[ $(awk '{print $3}' "/proc/$pid/stat") == Z ]] || exit 4
    fi
    group_absent "$pid" || exit 4
  done < "$directory/children"
  # This atomic marker is written only after every recorded PGID is absent.
  # Keep it permanently for this Pod lifetime; never reopen a used token.
  retain_audit || exit 4
  mkdir "$directory/closed"
  while read -r key; do
    [[ $key =~ ^u[0-4][0-9]-(ul|dl)$ ]] || exit 4
    rm -f -- "$directory/$key.json" "$directory/$key.meta" "$directory/$key.err"
  done < "$directory/keys"
  rm -f -- "$directory/ready" "$directory/owner" "$directory/children" "$directory/keys"
  exit 0
fi
for dependency in awk base64 date iperf3 setsid timeout wc sleep mv flock; do
  command -v "$dependency" >/dev/null || exit 5
done
umask 077
# Bound new work, not recovery. Never prune closed tokens: an old pending exec
# may still carry one. Cancellation must still be able to close its own token.
token_count=0
for token_directory in /tmp/cityverse-batch-*; do
  [[ -d $token_directory ]] || continue
  ((token_count+=1))
done
(( token_count < 4096 )) || exit 12
mkdir "$directory" || exit 6
printf '%s\n' "$manifest" > "$directory/manifest"
[[ $role != client ]] || mkdir "$directory/client"
declare -a keys=() pids=() starts=() endpoints=() ports=() ips=() tuns=() directions=() rates=()
listener_ports=
printf '%s %s\n' "$$" "$(start_time "$$")" > "$directory/owner"
cleanup() {
  trap - EXIT TERM INT
  local index pid current unresolved=0
  mkdir "$directory/cancelling" 2>/dev/null || true
  for index in "${!pids[@]}"; do
    pid=${pids[$index]}
    if [[ -e /proc/$pid/stat ]]; then
      current=$(start_time "$pid") || continue
      if [[ $current != "${starts[$index]}" ]]; then unresolved=1; continue; fi
      kill -TERM -- "-$pid" 2>/dev/null || true
    fi
  done
  # timeout --kill-after owns a final bound even if the exec channel disappears.
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  # Reaping the timeout leader alone says nothing about surviving descendants.
  # Preserve exact token/children records when a group cannot be proved absent.
  sleep 0.1
  for pid in "${pids[@]}"; do group_absent "$pid" || unresolved=1; done
  (( unresolved == 0 )) || return 4
  retain_audit || return 4
  mkdir "$directory/closed"
  for index in "${keys[@]}"; do
    rm -f -- "$directory/$index.json" "$directory/$index.meta" "$directory/$index.err"
  done
  rm -f -- "$directory/ready" "$directory/owner" "$directory/children" "$directory/keys"
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
durations=()
while IFS=$'\t' read -r key endpoint port ip tun direction rate profile extra; do
  [[ $key =~ ^u[0-4][0-9]-(ul|dl)$ && $endpoint =~ ^172\.22\.6[1-4]\.20$ ]] || exit 7
  [[ $port =~ ^52[0-9][0-9]$ && $ip =~ ^10\.10[1-4]\.[0-7]\.[0-9]{1,3}$ ]] || exit 7
  [[ $tun =~ ^uesimtun[0-9]+$ && $direction =~ ^(ul|dl)$ && $rate =~ ^[0-9]+$ ]] || exit 7
  (( rate >= 1 && rate <= 10000 )) || exit 7
  duration=5
  [[ -z $extra ]] || exit 7
  if [[ -n $profile ]]; then
    [[ $profile == audio-1mbps-embb-bidir10s-v2 && $rate == 4000 && $endpoint == 172.22.61.20 && $ip == 10.101.* ]] || exit 7
    case "$key:$direction:$port" in u00-ul:ul:5201|u00-dl:dl:5203|u01-ul:ul:5202|u01-dl:dl:5204) ;; *) exit 7;; esac
    duration=10
  fi
  keys+=("$key"); endpoints+=("$endpoint"); ports+=("$port"); ips+=("$ip")
  tuns+=("$tun"); directions+=("$direction"); rates+=("$rate")
  durations+=("$duration")
  printf -v hexport '%04X' "$port"
  listener_ports+="${listener_ports:+,}$hexport"
done < <(printf '%s' "$manifest" | base64 --decode)
(( ${#keys[@]} >= 1 && ${#keys[@]} <= 100 )) || exit 7
 if [[ ${durations[0]} == 10 || ${durations[0]} == 17 ]]; then
  printf 'v2\n' > "$directory/audit-v2"
fi
printf '%s\n' "${keys[@]}" > "$directory/keys"
: > "$directory/children"
[[ $role != client || $epoch == 0 ]] || exit 8
# Child expands these expressions in its own process, not in the parent.
# shellcheck disable=SC2016
child='set -u; directory=$1; key=$2; role=$3; shift 3
owner_live() {
  local value tail recorded_pid recorded_start extra
  local -a fields
  read -r recorded_pid recorded_start extra < "$directory/owner" || return 1
  [[ $recorded_pid == "$owner_pid" && $recorded_start == "$owner_start" && -z $extra ]] || return 1
  IFS= read -r value < "/proc/$owner_pid/stat" || return 1
  tail=${value##*) }; read -ra fields <<< "$tail"
  [[ ${fields[0]} != Z && ${fields[0]} != X && ${fields[19]} == "$owner_start" ]]
}
if [[ $role == client ]]; then
  read -r owner_pid owner_start < "$directory/owner" || exit 4
  read -r value < /proc/$$/stat; tail=${value##*) }; read -ra fields <<< "$tail"
  printf "%s %s %s\n" "$$" "${fields[19]}" "${fields[2]}" > "$directory/$key.armed"
  until [[ -f $directory/release ]]; do
    [[ ! -e $directory/cancelling && ! -e $directory/closed && $SECONDS -lt 20 ]] || exit 4
    owner_live || exit 4
    sleep 0.05
  done
  read -r epoch < "$directory/release"
  [[ $epoch =~ ^[0-9]+$ ]] || exit 8
  now=$EPOCHSECONDS
  (( epoch >= now + 2 && epoch <= now + 10 )) || exit 8
  while (( EPOCHSECONDS < epoch )); do
    [[ ! -e $directory/cancelling && ! -e $directory/closed && $SECONDS -lt 24 ]] || exit 4
    owner_live || exit 4
    sleep 0.02
  done
  (( EPOCHSECONDS <= epoch )) || exit 8
  [[ ! -e $directory/cancelling && ! -e $directory/closed ]] || exit 4
  owner_live || exit 4
fi
started=$(date +%s.%N)
# Read/check and command execution are not atomic with supervisor death.
if [[ $role == client ]]; then owner_live || exit 4; fi
"$@" > "$directory/$key.json" 2> "$directory/$key.err"; status=$?; finished=$(date +%s.%N); printf "%s %s %s\n" "$started" "$finished" "$status" > "$directory/$key.meta"'
listener_snapshot() {
  local require_all=$1
  awk -v ports="$listener_ports" -v require_all="$require_all" '
    BEGIN {
      count=split(ports, values, ",")
      for (i=1; i<=count; i++) wanted[values[i]]=1
    }
    $4 == "0A" {
      split($2, address, ":")
      port=address[length(address)]
      if (port in wanted) seen[port]=1
    }
    END {
      if (require_all) {
        for (port in wanted) if (!(port in seen)) exit 1
        exit 0
      }
      for (port in seen) exit 0
      exit 1
    }
  ' /proc/net/tcp
}
if [[ $role == server ]] && listener_snapshot 0; then exit 9; fi
for index in "${!keys[@]}"; do
  key=${keys[$index]}; port=${ports[$index]}; endpoint=${endpoints[$index]}
  if [[ $role == server ]]; then
    command=(iperf3 -s -1 -B "$endpoint" -p "$port" -J)
  else
    command=(iperf3 -c "$endpoint" -p "$port" -u -b "$((${rates[$index]} * 1000))" -l 1200 -t "${durations[$index]}" -B "${ips[$index]}" --bind-dev "${tuns[$index]}" -J --get-server-output)
    [[ ${directions[$index]} != dl ]] || command+=(-R)
  fi
  setsid timeout --signal=TERM --kill-after=2 30 bash -c "$child" batch-child "$directory" "$key" "$role" "${command[@]}" &
  pid=$!; pids+=("$pid"); starts+=("$(start_time "$pid")")
  printf '%s %s %s\n' "$key" "$pid" "${starts[-1]}" >> "$directory/children"
done
if [[ $role == server ]]; then
  for ((attempt=0;attempt<50;attempt++)); do
    listener_snapshot 1 && { ready=1; break; }
    ready=0
    sleep 0.1
  done
  (( ready == 1 )) || exit 10
  printf 'ready\n' > "$directory/ready"
else
  for ((attempt=0;attempt<80;attempt++)); do
    ready=1
    for key in "${keys[@]}"; do [[ -f $directory/$key.armed ]] || ready=0; done
    (( ready == 0 )) || break
    sleep 0.05
  done
  (( ready == 1 )) || exit 10
  printf 'ready\n' > "$directory/ready"
fi
for pid in "${pids[@]}"; do wait "$pid" || true; done
for key in "${keys[@]}"; do
  [[ -f $directory/$key.meta && -f $directory/$key.json ]] || exit 11
  (( $(wc -c < "$directory/$key.json") <= 1048576 )) || exit 11
  read -r started finished status < "$directory/$key.meta"
  printf 'BATCHv1\t%s\t%s\t%s\t%s\t' "$key" "$started" "$finished" "$status"
  base64 -w0 "$directory/$key.json"
  printf '\n'
done
'''


_LEGACY_TUN_CHECK = '^uesimtun[0-9]+$'


_PINNED_PORT_GUARD = r'[[ $port =~ ^52[0-9][0-9]$ && $ip =~ ^10\.10[1-4]\.[0-7]\.[0-9]{1,3}$ ]] || exit 7'


_SHARD_PORT_GUARD = r'[[ $port =~ ^(5[2-9]|6[01])[0-9][0-9]$ && $ip =~ ^10\.10[1-4]\.[0-7]\.[0-9]{1,3}$ ]] || exit 7'


_PINNED_PROFILE_GUARD = '''  duration=5
  [[ -z $extra ]] || exit 7
  if [[ -n $profile ]]; then
    [[ $profile == audio-1mbps-embb-bidir10s-v2 && $rate == 4000 && $endpoint == 172.22.61.20 && $ip == 10.101.* ]] || exit 7
    case "$key:$direction:$port" in u00-ul:ul:5201|u00-dl:dl:5203|u01-ul:ul:5202|u01-dl:dl:5204) ;; *) exit 7;; esac
    duration=10
  fi'''


_PINNED_SHARD_AUDIT_PROFILE = 'elif [[ $profile == round-500-bidir17s-v3 ]]; then'


_SHARD_AUDIT_PROFILE = 'elif [[ $profile == round-500-bidir18s-v4 ]]; then'


_PINNED_AUDIT_MARKER = 'if [[ ${durations[0]} == 10 || ${durations[0]} == 17 ]]; then'


_SHARD_AUDIT_MARKER = 'if [[ ${durations[0]} == 10 || ${durations[0]} == 18 ]]; then'


_PINNED_SERVER_READINESS = 'for ((attempt=0;attempt<50;attempt++)); do\n    listener_snapshot 1'


_SHARD_SERVER_READINESS = f'for ((attempt=0;attempt<{SHARD_SERVER_READINESS_ATTEMPTS};attempt++)); do\n    listener_snapshot 1'


_PINNED_CANCEL_READY_GATE = '[[ -f $directory/ready && -f $directory/children && -f $directory/keys ]] || exit 4'


_SHARD_CANCEL_COMPLETE_GATE = '[[ -f $directory/children && -f $directory/keys ]] || exit 4'


_PINNED_AUDIT_FILES = 'for name in manifest owner children keys ready; do'


_SHARD_AUDIT_FILES = 'for name in manifest owner children keys; do'


_SHARD_PROFILE_GUARD = '''  [[ $profile == round-500-bidir18s-v4 && -z $extra ]] || exit 7
  duration=18'''


_CLIENT_LAUNCH_POINT = '''  owner_live || exit 4
fi
started=$(date +%s.%N)'''


_CHILD_TIMEOUT = 'setsid timeout --signal=TERM --kill-after=2 30 bash -c'


_SHARD_CHILD_TIMEOUT = f'''child_timeout={SHARD_CLIENT_CHILD_TIMEOUT_SECONDS}
  [[ $role != server ]] || child_timeout={SHARD_SERVER_CHILD_TIMEOUT_SECONDS}
  setsid timeout --signal=TERM --kill-after=2 "$child_timeout" bash -c'''


_SHARD_CLIENT_LAUNCH = '''  owner_live || exit 4
  # Fixed code derives a bounded slot from the already validated flow key.
  # Ten UE pairs occupy slots 0..19; larger shards reuse those slots rather
  # than accepting a caller-controlled delay or extending the launch window.
  ue_index=${key:2:1}
  direction_slot=0; [[ ${key##*-} != dl ]] || direction_slot=1
  launch_slot=$((ue_index * 2 + direction_slot))
  printf -v launch_delay '0.%03d' "$((launch_slot * __INTERVAL_MS__))"
  sleep "$launch_delay"
  [[ ! -e $directory/cancelling && ! -e $directory/closed && $SECONDS -lt 25 ]] || exit 4
  owner_live || exit 4
fi
started=$(date +%s.%N)'''.replace('__INTERVAL_MS__', str(SHARD_LAUNCH_INTERVAL_MS))


def _fixed_worker_variant(*replacements):
    """Derive reviewed fixed scripts without changing the pinned legacy bytes."""
    script = WORKER_SCRIPT
    for old, new in replacements:
        if script.count(old) != 1:
            raise RuntimeError('Pinned worker source for fixed profile changed')
        script = script.replace(old, new)
    return script


FREE_RAN_WORKER_SCRIPT = _fixed_worker_variant((_LEGACY_TUN_CHECK, '^ueTun[0-9]+$'))


SHARD_WORKER_SCRIPT = _fixed_worker_variant((_PINNED_PORT_GUARD, _SHARD_PORT_GUARD),
    (_PINNED_PROFILE_GUARD, _SHARD_PROFILE_GUARD),
    (_PINNED_SHARD_AUDIT_PROFILE, _SHARD_AUDIT_PROFILE),
    (_PINNED_AUDIT_MARKER, _SHARD_AUDIT_MARKER),
    (_PINNED_SERVER_READINESS, _SHARD_SERVER_READINESS),
    (_PINNED_CANCEL_READY_GATE, _SHARD_CANCEL_COMPLETE_GATE),
    (_PINNED_AUDIT_FILES, _SHARD_AUDIT_FILES),
    (_CLIENT_LAUNCH_POINT, _SHARD_CLIENT_LAUNCH),
    (_CHILD_TIMEOUT, _SHARD_CHILD_TIMEOUT))


FREE_RAN_SHARD_WORKER_SCRIPT = _fixed_worker_variant((_PINNED_PORT_GUARD, _SHARD_PORT_GUARD),
    (_PINNED_PROFILE_GUARD, _SHARD_PROFILE_GUARD), (_LEGACY_TUN_CHECK, '^ueTun[0-9]+$'),
    (_PINNED_SHARD_AUDIT_PROFILE, _SHARD_AUDIT_PROFILE),
    (_PINNED_AUDIT_MARKER, _SHARD_AUDIT_MARKER),
    (_PINNED_SERVER_READINESS, _SHARD_SERVER_READINESS),
    (_PINNED_CANCEL_READY_GATE, _SHARD_CANCEL_COMPLETE_GATE),
    (_PINNED_AUDIT_FILES, _SHARD_AUDIT_FILES),
    (_CLIENT_LAUNCH_POINT, _SHARD_CLIENT_LAUNCH),
    (_CHILD_TIMEOUT, _SHARD_CHILD_TIMEOUT))


def worker_command(role, token, jobs=(), *, epoch=0, profile=LEGACY_PROFILE):
    """Only fixed shell code plus validated argv; never eval/interpolate inputs."""
    v2=_profile(profile)
    if v2:
        from backend.onprem.domain.evidence.batch import validate_jobs
        validate_jobs(jobs,partial=True)
    elif any(j.duration != (SHARD_DURATION_SECONDS if profile == SHARD_PROFILE else 5) for j in jobs):
        raise PolicyBlocked('Worker duration does not match profile')
    _text(token, r'[a-f0-9]{32}', 'worker token')
    if role not in ('server', 'client', 'ready', 'client_ready', 'release', 'cancel', 'status') or type(epoch) is not int or epoch < 0:
        raise PolicyBlocked('Invalid worker mode or schedule')
    if role=='status' and (profile not in (COMMISSIONING_PROFILE, SHARD_PROFILE) or not jobs or epoch!=0):
        raise PolicyBlocked('Readonly status requires an exact retained-audit manifest')
    if role in ('server', 'client', 'client_ready', 'release') and (not jobs or len(jobs) > 100):
        raise PolicyBlocked('Empty or oversized worker group')
    families = {('free-ran-ue' if re.fullmatch(r'ueTun[0-9]+', j.tun) else 'ueransim') for j in jobs}
    if len(families) > 1:
        raise PolicyBlocked('Mixed RAN TUN families cannot share a worker group')
    script = ((FREE_RAN_SHARD_WORKER_SCRIPT if families == {'free-ran-ue'} else SHARD_WORKER_SCRIPT)
              if profile == SHARD_PROFILE else
              (FREE_RAN_WORKER_SCRIPT if families == {'free-ran-ue'} else WORKER_SCRIPT))
    manifest = worker_manifest(jobs, profile=profile)
    return ['bash', '-c', script, 'cityverse-batch', role, token, str(epoch),
            base64.b64encode(manifest.encode()).decode()]
