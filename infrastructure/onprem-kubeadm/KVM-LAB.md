# Dedicated local kubeadm lab

The retained lab was originally created on 2026-09-28 (Asia/Taipei) as four
Ubuntu guests. Its current definition is three VMs: `cv5g-cp` combines the
kubeadm control-plane and 5GC control workloads, `cv5g-upf` carries all four
slice UPFs, and `cv5g-ran` carries gNB/UE workloads. This definition has not yet
passed live three-VM acceptance; historical results below belong to the earlier
four-VM incarnation.
All four original Ubuntu 22.04 guests joined Kubernetes v1.34.12 and reached Ready;
kernel 5.15.0-191-generic, containerd 2.2.1. UPF guest has loaded and installed
official gtp5g v0.10.1 (commit `f6892995e4be4ecec06362505bb54af5b2525897`),
with QoS default 0. Original 0.9.14 rollback binary remains at
`/home/ubuntu/gtp5g-v0.9.14.rollback.ko`. See `docs/onprem-policy-platform-gate.md`
for compatibility/effect evidence and clean-workload rollback requirements.
Flannel v0.28.9 and pinned Multus v4.2.2-thick each reached 4/4 Ready.
Those readiness observations alone are infrastructure evidence, not UE/PDU acceptance.
The later generation-8 run independently passed actual 50-UE registration/PDU/
traffic evidence (13 eMBB, 13 URLLC, 12 mMTC, 12 V2X) without a per-UE repair or
NF restart during that attempt; details and raw evidence are recorded below.
Subsequently, the 1-UE smoke gate passed independently: SUPI
`imsi-208930100000001`, eMBB SST1/SD000001, PDU session 1 PS-ACTIVE,
UE address `10.101.0.1` on `uesimtun0`; `ping -I uesimtun0 -c 3 -W 3
172.22.61.20` received 3/3 replies. SMF selected `upf-embb` and logged accepted
PFCP establishment/modification. Raw commands, Pod UID and logs:
`.cache/kubeadm-lab/single-ue-independent-20260927T184501Z.json`.
This does not establish the 100/500/1,000-UE capacity gates.

SMF topology recovery: use one abstract `ran-access` AN linked to all four UPFs,
because the official SMF chooses the first AN before its slice-aware UPF search.
Four disconnected abstract edges caused the observed initial PDU failure.
Only SMF ConfigMap + checksum rollout changed; all four physical gNBs, VLANs,
UPFs and dedicated /21 pools remain. After rollout, all four PFCP associations
were accepted at 2026-09-27T18:43:34Z before the successful PDU creation.
Original configuration/Deployment/logs are in
`.cache/kubeadm-lab/smf-before-topology-20260927T184023Z.json`;
rollback manifest: `.cache/kubeadm-lab/smf-topology-rollback.yaml`.
Rollback is not performed; it would restore the known allocation defect.

The earlier topology-fix full render had 95 resources, 21 Deployments; all 95 schema-valid and
server dry-run accepted. The live fix applied only the two owned SMF resources.
Its historical byte SHA-256 was:
`68d199ef592c90346c9b13c0bcad5c00c517f9e4773a34b271e7e26fcf424815`.
Renderer LF-normalized content SHA-256:
`b435de293af1d5d08ec44837f5a218ec494e7a1a57572c6da04a595f72b6776d`.
These differ because Windows writes CRLF; do not compare the text hash to
`certutil`'s file-byte hash. The source checkout remains unmodified.

The subsequent 100-UE burst did not pass: CPU throttling occurred in auth NFs,
and MongoDB had two liveness-timeout restarts (not OOM). The dedicated lab now
removes CPU ceilings only from AMF/AUSF/NRF/UDM/UDR/MongoDB, retaining their CPU
requests, memory limits and persistent data. Six-resource schema and server
dry-run validation passed, followed by sequential Ready rollouts. MongoDB's
post-rollout actual probe returned `{ ok: 1 }` in 1.19 seconds including exec.
This is a measured mitigation, not proof of 50-UE acceptance by itself.

After protocol-driven old-session cleanup had already proved AMF/UPF empty,
the AMF was scaled to zero before replacement to avoid duplicate static N2 IPs.
UERANSIM retained a stale `is-ngap-up: true` after SCTP shutdown, so four gNBs
were explicitly recreated with no UE Pods. New AMF logs then proved four
SCTP accepts and NG Setup request/response pairs from `172.22.2.21` through `.24`
at 2026-09-27T19:36:37–42Z. These maintenance rollouts are not graceful-session
cleanup evidence. SMF and all UPFs were untouched by this resource mitigation.
Evidence/rollback: ignored `cpu-before-20260927T192318Z.json`,
`cpu-limits-rollback.yaml`, `cpu-rollout-*.json`, and `gnb-reconnect-evidence.json`.
The six-resource-fix render byte SHA-256:
`e75427c87a57e3e53537be1e517f8afbfd05a71385a7a89a11b125e01b6c9d02`;
LF-normalized content SHA-256:
`19f040d5ec314d5ef759400aab6e6dd396031ed84395ff05eb93ac43cab8c168`.

NRF restart recovery is a separate mandatory readiness gate: the live resource
rollout left PCF/SMF/NSSF undiscoverable even though their Pods were Ready.
After fresh AMF-empty and all four UPFs empty evidence, approved normal SMF and
NSSF restarts restored their profiles; all four PFCP associations were accepted
at 19:41:50Z. PCF was restarted last. All seven required NF types then had exactly
one REGISTERED profile. Existing UE intent was preserved; no UPF was restarted.
Raw before/after evidence: `.cache/kubeadm-lab/nrf-profile-recovery.json`.
Run this read-only gate after any NRF maintenance, before accepting UE work:

```powershell
python infrastructure/onprem-kubeadm/runtime.py check-nf-registration --inventory infrastructure/onprem-kubeadm/inventory.kvm-lab.json --kubeconfig .cache/kubeadm-lab/kubeconfig --kubectl .cache/kubeadm-lab/bin/kubectl.exe
```

It rejects missing, duplicate or non-REGISTERED NF profiles. It does not restart
anything, prove current gNB associations, or count as UE/PDU/traffic acceptance.

Generation 6 later achieved actual 50-UE evidence (13/13/12/12), including a
documented one-UE normal deregistration/re-registration recovery; this is not an
unassisted first-attempt result. Independent raw AMF/SMF/native-UPF joins passed
for all 50 at 19:58:00Z. Four sampled UE TUN probes each received 3/3 replies from
the correct slice N6 endpoint, with unchanged Pod UID and matching kernel rules.
Artifacts: `independent-50-native-20260927T195800Z.json`,
`four-slice-g6-20260927T195816Z.json`, `capacity-20260927T195813Z.json` in ignored cache.
All nodes were Ready with no pressure; actual core/RAN CPU was 1292m/1031m and
available memory 1524/2930 MiB. These are point-in-time observations, not a
1000-UE capacity claim. PCF still showed active 200m-quota throttling. After the
frontend's normal generation-7 stop and independent AMF/UPF-empty/no-UE-Pod guards,
the CPU-only PCF mitigation was applied. The new PCF was Ready with `cpu.max`
showing `max 100000` and zero throttled periods; all seven NRF profiles remained
uniquely REGISTERED. SMF/UPFs were not restarted. Evidence:
`pcf-cpu-rollout-evidence.json`. The HTTP/2 failure cause is not conclusively
attributed to CPU.
The PCF-inclusive render byte SHA-256 is
`199298ce97b8b64c833480f20e28e3a4fb1032ea8a1ce2e1a243199d01af12eb`
(LF content: `8c8563ef1e26f2df37a157b16d468dfa746d048942f70acd6987e198e745c849`).

The subsequent unassisted generation-8 run passed the independent 50-UE join:
50 unique connected AMF SUPIs, 50 activated SMF contexts, matching UE IP/session,
and exactly 13/13/12/12 installed PDR/FAR sessions on their designated UPFs.
Fresh four-slice TUN samples each received 3/3 replies from their own N6 endpoint,
with Pod UID unchanged and matching native UPF evidence. These were obtained
after the controller reported its stable established state, not inferred from
Pod readiness or requested counts. Ignored raw artifacts:

- `independent-50-native-20260927T200747Z.json`
- `four-slice-g8-20260927T200808Z.json`
- `capacity-20260927T200803Z.json`
- `cgroups-g8-20260927T200825Z.json`

At that point all four nodes were Ready with no memory/disk/PID pressure.
Core/RAN actual CPU was 1536m/1149m and available memory 1475/2918 MiB.
Paired cgroup observations for nine NFs, including PCF, recorded zero additional
throttled periods and no OOM events. This is 50-UE development-lab evidence;
it does not establish 1000-UE capacity, production isolation, or causality for
every earlier transient HTTP/2 error. Final normal UI-stop evidence is maintained
in the main live-UE validation report.

Four gNBs reported NGAP up with distinct gNB IDs 1 through 4. A host-admin
network-namespace check passed all eight N2/N3 ICMP tests (two packets each,
zero loss); this bypasses neither UE registration nor counts as UE traffic evidence.
Repeat with `kvm_lab.py check-ran-networks` through WSL. gNB containers deliberately
drop NET_RAW, so direct `kubectl exec ping` is not a valid preflight method here.

Additional observed preflight (`kvm_lab.py check-core-networks`):

| Path | Selected interface/source | ICMP observation |
|---|---|---|
| SMF → UPFs .21/.22/.23/.24 | n4 / 172.22.4.10 | four tests, each 2/2 replies |
| Each UPF → own N6 .20 | n6 / 172.22.61–64.10 | four tests, each 2/2 replies |
| eMBB gNB → URLLC UPF 172.22.32.10, bound n3 | n3 / 172.22.31.20 | 0/2 replies |
| eMBB UPF → URLLC endpoint 172.22.62.20, bound n6 | n6 / 172.22.61.10 | 0/2 replies |

For the two cross-slice destinations, an **unbound** route lookup selected the
default eth0 route through 10.244.3.1 / 10.244.2.1 respectively. Only the
explicitly interface-bound ICMP attempts were tested; this is not proof that all
alternative paths, protocols, spoofed addresses or privileged workloads are isolated.
No routes or firewall rules were changed by these checks. Full route and reply
outputs are saved in ignored `.cache/kubeadm-lab/core-network-checks.json`.
These admin-originated packets do not traverse a UE TUN or establish a PDU session.

| Guest | Management IP | RAM | vCPU |
|---|---|---:|---:|
| cv5g-cp (control-plane + core target) | 192.168.240.11 | 3 GiB | 4 |
| cv5g-upf | 192.168.240.13 | 2 GiB | 2 |
| cv5g-ran | 192.168.240.14 | 4 GiB | 4 |

All disks, SSH keys, logs and kubeconfigs reside in ignored
`D:/projects/5GCityVerse/.cache/kubeadm-lab`. Never commit or print keys or kubeconfig contents.
Windows kubeconfig: `.cache/kubeadm-lab/kubeconfig`; explicit context:
`cityverse-kubeadm-lab`; API endpoint: `https://127.0.0.1:16443`.
Pinned Windows client: `.cache/kubeadm-lab/bin/kubectl.exe`.
No default kubecontext was changed.

```powershell
.cache/kubeadm-lab/bin/kubectl.exe --kubeconfig .cache/kubeadm-lab/kubeconfig --context cityverse-kubeadm-lab get nodes
wsl -d Ubuntu -u root -- python3 /mnt/d/projects/5GCityVerse/infrastructure/onprem-kubeadm/kvm_lab.py ssh --node 13 --command "modinfo -F version gtp5g"
```

Resume the three retained target guests with `kvm_lab.py create`, then `kvm_lab.py start-relay`
(both through the WSL invocation above). Existing disks and cluster state are reused.
`kvm_lab.py stop` schedules shutdown only in the four named guests and stops only
the verified task-owned API relay; it retains disks, keys, bridges and scoped NAT rules.
Stop/resume code is provided but has not been exercised against the live test run.
Do not run `init`, rebuild modules or recreate disks merely to resume.

Guest network NICs: mgmt0, data0 and dn0. Dedicated WSL bridges are cv5g-mgmt,
cv5g-data, cv5g-dn; VLAN masters are listed in inventory.kvm-lab.json.
Only the management subnet has scoped outbound NAT. N6 local .20 endpoints are
available inside each slice; N6 .1 external gateways are not yet configured.
Flannel does not enforce NetworkPolicy; Multus secondary interfaces are not
isolated by ordinary Kubernetes NetworkPolicy. This is a private development lab,
not a hardened multi-tenant deployment. WebConsole is ClusterIP, with loopback
port forwarding only. No external NodePort or LoadBalancer service is emitted.

Storage: task-owned Retain local PV `cityverse-mongodb`, 10 GiB on core guest,
StorageClass `cityverse-local`; PVC `datadir-mongodb-0` was observed Bound.
Runtime rendered manifests are applied explicitly to the dedicated context;
the Helm release itself is not installed. Upstream source remains unchanged.

Recovered bootstrap issue: a pre-created kubelet conffile prompted dpkg and
cloud-init reported error. All four guests were repaired noninteractively,
`dpkg --audit` was empty, node-IP settings verified, exact package versions held.
Original cloud-init error logs are retained; they are not rewritten as success.
The generator regression is covered by test_kvm_lab.py.
