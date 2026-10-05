# kubeadm on-prem runtime

Implemented: a deterministic renderer using the unchanged official Helm source at
`v4.2.2`, revision `0d0b4b392bbb1b099acb9a1b37c39e0647ff6d4c` (chart version `1.1.7`),
four dedicated UPFs, four free-ran-ue gNBs, isolated N3/N6 attachments and persistent
MongoDB. The dedicated KVM lab definition now uses three nodes: the kubeadm
control-plane also carries the core role, while UPF and RAN remain isolated.
The three-node lab is live; see [KVM-LAB.md](KVM-LAB.md) for connection details.
The 2026-10-03 free-ran-ue capacity gate passed 500/500 registration, PDU and N6
traffic, followed by normal deregistration and native zero-residual cleanup.
This does not imply 1,000-UE acceptance.

## Render and inspect

Install Python 3.10+, PyYAML, Git and Helm 3. Copy `inventory.example.json` to a
site inventory and set the kubeadm context, three distinct nodes, the combined
control-plane/core marker, SSH targets,
StorageClass and actual VLAN parent interface names. All example addresses are
planning values; provision those networks or change the generator before install.

```sh
python infrastructure/onprem/kubeadm/runtime.py render --inventory site.json
kubeconform -strict -summary -ignore-missing-schemas artifacts/onprem-kubeadm/runtime.yaml
```

Run the read-only preflight from WSL/Linux with an explicit kubeconfig, context in
the inventory, private SSH identity, and pinned host keys. For the KVM lab, from
the repo root inside WSL Ubuntu:

```sh
python infrastructure/onprem/kubeadm/runtime.py preflight \
  --inventory infrastructure/onprem/kubeadm/inventory.kvm-lab.json \
  --kubeconfig .cache/kubeadm-lab/kubeconfig \
  --kubectl /usr/local/bin/kubectl \
  --ssh-identity .cache/kubeadm-lab/id_ed25519 \
  --ssh-known-hosts .cache/kubeadm-lab/known_hosts
```

The identity is copied into a private `/dev/shm` file only for each SSH check.
SSH ignores user/system config and global known-host files; an unknown or changed
host key fails the preflight. It does not switch the default kubectl context.

Rendering uses a fresh temporary upstream checkout, verifies the exact revision
and clean source before/after dependency packaging, runs strict Helm lint, compares
two template renders, validates topology and emits a SHA-256 report, dependency
lock, values and self-contained chart package. No patch or post-render mutation of
upstream templates is performed. The committed immutable Git lock additionally
covers bundled transitive chart archives; generated `Chart.lock` alone does not.

`--upstream PATH` permits a previously downloaded, clean checkout of the exact
revision. Dirty or wrong-revision checkouts fail before rendering.

## Host/network prerequisites

Use Linux kubeadm with containerd, a primary CNI, Multus plus ipvlan/static CNI
binaries on each worker, persistent storage and working inter-node VLAN trunks.
Load SCTP and enable IPv4 forwarding; UPF nodes must load a kernel-compatible
`gtp5g` module. Label nodes `cityverse.io/role=core|upf|ran`; label verified UPF
nodes `cityverse.io/gtp5g-ready=true`. Control-plane and core share `cv5g-cp`.
Before backend mutation, the runtime namespace must have the explicit ownership
label `cityverse.io/platform=kubeadm`; the driver refuses an unlabeled namespace.

| Network | Address assignment |
|---|---|
| N2 172.22.2.0/24 | AMF .10; gNB eMBB/URLLC/mMTC/V2X .21/.22/.23/.24 |
| N4 172.22.4.0/24 | SMF .10; four UPFs .21/.22/.23/.24 |
| N3 172.22.31–34.0/24 | one VLAN per slice; UPF .10, gNB .20 |
| N6 172.22.61–64.0/24 | one VLAN per slice; gateway .1, UPF .10, ICMP endpoint .20 |
| UE pools | eMBB 10.101.0.0/21; URLLC 10.102.0.0/21; mMTC 10.103.0.0/21; V2X 10.104.0.0/21 |

The N6 probe targets are kernel ICMP responders on secondary interfaces. UPFs
MASQUERADE UE packets onto N6 and use source policy routing. The default Pod CNI
carries SBI and free-ran-ue control/data traffic; N3/N6 user-plane traffic uses Multus.
S-NSSAIs are respectively 1/000001, 2/000002, 3/000004, 4/000005, DNN `internet`.
The gNB headless Services are `gnb-embb`, `gnb-urllc`, `gnb-mmtc`, `gnb-v2x`.

Preflight is read-only and always passes the explicit inventory context. It rejects
kind, Docker Desktop, minikube and EKS contexts; verifies kubeadm-config, node roles,
Linux/containerd/readiness, Multus readiness, storage, NIC presence and kernel
modules through SSH. Host checks return `preflight=incomplete` with route verification
and cross-Pod connectivity pending; route listing alone is not treated as successful
routing verification. It does not replace cross-Pod routing or session evidence.

## Official chart constraints resolved through supported extension points

At the pinned revision, `free5gc-smf/templates/smf-configmap.yaml` hardcodes one
S-NSSAI and ULCL whenever Multus is enabled. `free5gc-upf` exposes only the fixed
single/ULCL topology. Therefore those two subcharts are disabled and project-owned
SMF/four-UPF manifests use official images and documented configuration schemas.
Other NFs and MongoDB retain the official dependency.
The SMF abstract topology uses one logical `ran-access` AN vertex connected to
all four dedicated UPFs. Upstream `selectUPPathSource` selects an arbitrary first
AN before UPF matching; four disconnected AN→UPF edges caused real PDU allocation
failure. This logical model does not merge the four physical gNBs, N3 VLANs,
S-NSSAIs or UE pools. Each UPF remains eligible only for its assigned slice.
The fix was deployed as only the owned SMF ConfigMap and its checksum-triggered
Deployment rollout, without changing the SMF image or other NFs.
The official NSSF also hardcodes old slice mappings and PLMN 466/92 outside its
values configuration. It is disabled and replaced by a project-owned NSSF using the
official image, exactly four NSI mappings, PLMN 208/93 and no invented AMF UUIDs.
AMF values omit the duplicated serviceNameList already supplied by its template.
Every ConfigMap YAML payload is parsed with duplicate-key rejection during render.

AMF's NAD enable flag also gates the built-in attachment annotation. We disable
that NAD and set its supported `podAnnotations` to our N2 network; the AMF retains
Multus configuration. NRF contains two readinessProbe keys when its optional probe
is enabled; values disable that optional block, retaining the unconditional probe.
Owned SMF/UPF/gNB/N6 Deployments use `Recreate` because their secondary addresses
are static. Upstream AMF lacks a strategy override and uses Kubernetes' default
RollingUpdate: a live upgrade requires an explicitly controlled stop/recreate for
AMF to avoid two Pods claiming N2 .10. Automated upgrade is therefore not accepted
yet. No post-render patch is used to conceal this upstream limitation.

## Deployment and acceptance remain gated

The tool intentionally has no install command. After successful site preflight,
review the generated package and server-side dry-run in the explicit kubeadm context.
Then deploy using the generated package and `values.yaml`, with that same explicit
context and namespace. Never use the workstation's default context.
Owned resources have an explicit namespace; upstream resources follow Helm's
release namespace and may omit `metadata.namespace`. Never use bare `kubectl apply`
on the artifact: server dry-run/apply must pass both `--context <site-context>` and
`--namespace free5gc-onprem`. Helm invocations must likewise pass `--kube-context`
and `--namespace` explicitly. The renderer excludes upstream Helm test-hook Pods
using `--skip-tests`; they contain an unpinned busybox image. Do not run `helm test`
on the packaged upstream dependency; its test hooks are outside this acceptance path.

Subscriber credentials are supplied separately by the backend provisioning workflow
in Secret `cityverse-ue-credentials`, key `groups.json`, containing four key/OPc pairs.
No USIM keys are emitted by this renderer. UE workloads remain backend-owned.

Before cutover, run 1/10/100/500/1000 UE gates with per-UE AMF, SMF, UPF/PFCP,
TUN/IP and N6 request/reply evidence stable for 60 seconds. Pod TCP/UDP readiness
does not establish NGAP/N4 association or prove those gates. Keep legacy runtime
assets and backups until successful live acceptance and rollback rehearsal.

All Deployment/StatefulSet containers and init containers reference registry-verified
digests from `images.lock.json`. Registry manifest resolution and actual lab node
image pulls were checked. MongoDB's upstream init container still
installs `tini` from Debian repositories at startup, so fully offline/reproducible
package installation requires a separately built and verified site init image.

Outstanding acceptance gates: complete native evidence and traffic validation,
cross-node VLAN routing failure tests, actual
1000 UE capacity, backup/rollback rehearsal. Official dependency includes demonstration NF TLS keys;
replace those with site-managed certificates before exposing SBI beyond the lab.

## Validation record

Local checks: strict Helm lint and deterministic template render passed; 95
resources / 21 Deployments; kubeconform with Kubernetes 1.34.0 plus CRD-catalog
schema locations validated all 95, 0 invalid, 0 errors, 0 skipped. NADs were checked as Multus
`k8s.cni.cncf.io/v1` with JSON `spec.config`, ipvlan and static IPAM.

| Helm-validator stage | Result |
|---|---|
| 1 tools | Helm/kubeconform available; yamllint unavailable |
| 2 chart structure | required files present; helpers unnecessary for object-list template |
| 3 strict lint | passed |
| 4 template | identical consecutive outputs |
| 5 YAML | PyYAML parse and kubeconform; yamllint skipped |
| 6 CRD | 10 NAD definitions inspected and accepted by installed Multus CRD server dry-run |
| 7 schema | 95 valid, 0 skipped using Kubernetes 1.34.0 plus CRD catalog |
| 8 server dry-run | 95 resources passed on dedicated kubeadm v1.34.12 |
| 9 security | 4 privileged UPFs required; image digests locked; upstream demo certs; private ClusterIP only; Flannel does not enforce NetworkPolicy |
| 10 report | actual 4-node Ready, 21-Deployment readiness, four gNB NGAP true and four UPFs 2/2 Ready observed; no PDU acceptance claim |

Primary sources: [official chart](https://github.com/free5gc/free5gc-helm/tree/v4.2.2),
[Multus usage](https://github.com/k8snetworkplumbingwg/multus-cni/blob/master/docs/how-to-use.md),
[kubeadm](https://kubernetes.io/docs/setup/production-environment/tools/kubeadm/create-cluster-kubeadm/).
