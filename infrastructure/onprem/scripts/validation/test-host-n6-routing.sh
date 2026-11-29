#!/bin/bash
set -eu
# Run in a private PID, network and mount namespace so the collision census
# can see only the test links, including both simulated workload namespaces.
if [ "${1:-}" != --isolated ]; then
  export ORIGINAL_NETNS="$(readlink /proc/self/ns/net)"
  exec unshare --net --pid --fork --mount --mount-proc --propagation private bash "$0" --isolated
fi
test "$(readlink /proc/self/ns/net)" != "$ORIGINAL_NETNS"
mount -t tmpfs tmpfs /run
mkdir /run/netns /run/state
mount -t sysfs sysfs /sys
unshare -n sleep 120 & upf=$!
unshare -n sleep 120 & app=$!
trap 'kill "$upf" "$app" 2>/dev/null || :' EXIT
for p in "$upf" "$app"; do
  while test "$(readlink /proc/$p/ns/net)" = "$(readlink /proc/self/ns/net)"; do sleep 0.02; done
done
ip link add cv-n6-embb type dummy
ip link set cv-n6-embb up
ip link add link cv-n6-embb name cv-gw-embb type ipvlan mode l2
ip link set cv-gw-embb up
ip addr add 172.22.61.1/24 dev cv-gw-embb
ip link add link cv-n6-embb name n6 type ipvlan mode l2
ip link set n6 netns "$upf"
u(){ nsenter -t "$upf" -n "$@"; }
a(){ nsenter -t "$app" -n "$@"; }
u ip link set n6 up
u ip addr add 172.22.61.10/24 dev n6
u ip route add default via 172.22.61.1
ip link add cni0 type veth peer name recv
ip link set recv netns "$app"
ip link set cni0 up
ip addr add 10.244.0.1/16 dev cni0
a ip link set recv up
a ip addr add 10.244.22.97/16 dev recv
a ip route add default via 10.244.0.1
sysctl -qw net.ipv4.ip_forward=1 net.ipv4.conf.all.rp_filter=0 net.ipv4.conf.cv-n6-embb.rp_filter=2
if ip -4 route get 10.244.22.97 from 172.22.61.10 iif cv-n6-embb; then exit 3; fi
if u ping -n -c 1 -W 1 10.244.22.97; then exit 4; fi
python - <<'PY'
import json
from pathlib import Path
from subprocess import check_output
links = json.loads(check_output(['ip', '-j', 'link']))
Path('/run/state/links.json').write_text(json.dumps({
    'bootId': Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
    'links': {r['ifname']:r['ifindex'] for r in links},
}))
PY
configure() {
  python - "$1" <<'PY'
import sys
from pathlib import Path
from backend.onprem.operations.deployment.host_n6 import configure
configure(Path('/run/state'), ('172.22.61.10', '172.22.61.1', '172.22.61.254'), sys.argv[1] == 'apply')
PY
}
cp /run/state/links.json /run/state/original.json
python - <<'PY'
import json
from pathlib import Path
path = Path('/run/state/links.json')
receipt = json.loads(path.read_text())
receipt['links']['cv-n6-embb'] += 1
path.write_text(json.dumps(receipt))
PY
if configure apply > /run/rejected 2>&1; then exit 9; fi
grep -F 'original project-owned N6 host links' /run/rejected
mv /run/state/original.json /run/state/links.json
a ip addr add 172.22.61.254/32 dev lo
if configure apply > /run/rejected 2>&1; then exit 6; fi
grep -F 'used by another network namespace' /run/rejected
a ip addr del 172.22.61.254/32 dev lo
configure plan
if u ping -n -c 1 -W 1 10.244.22.97; then exit 7; fi
configure apply
configure apply
python - <<'PY'
import json
from pathlib import Path
manifest = json.loads(Path('/run/state/links.json').read_text())
assert manifest['n6Parent'] == dict(parent='cv-n6-embb', address='172.22.61.254/32',
                                    scope='host', ifindex=manifest['links']['cv-n6-embb'])
PY
ip -4 route get 10.244.22.97 from 172.22.61.10 iif cv-n6-embb
u ping -n -c 2 -W 1 10.244.22.97
sysctl net.ipv4.conf.cv-n6-embb.rp_filter
ip addr del 172.22.61.254/32 dev cv-n6-embb
if u ping -n -c 1 -W 1 10.244.22.97; then exit 5; fi
# Exercise decommission with a simulated empty cluster and real kernel links.
# A changed address must block deletion before either original link is touched.
mkdir /run/test-bin
cat > /run/test-bin/kubectl <<'SH'
#!/bin/sh
case "$*" in
  *"get namespaces -o json"|*"get network-attachment-definitions --all-namespaces -o json")
    echo '{"items": []}' ;;
  *) exit 1 ;;
esac
SH
chmod +x /run/test-bin/kubectl
touch /run/test-config
cleanup() {
  PATH="/run/test-bin:$PATH" bash infrastructure/onprem/scripts/remove-host-network.sh     --kubeconfig /run/test-config --context isolated --owned-links-file /run/state/links.json --apply
}
if cleanup >/run/rejected 2>&1; then exit 8; fi
grep -F 'N6 parent address changed' /run/rejected
ip link show cv-gw-embb >/dev/null
configure apply
u ip link del n6
cleanup
if ip link show cv-n6-embb 2>/dev/null || ip link show cv-gw-embb 2>/dev/null; then exit 10; fi
ip link show cni0 >/dev/null
