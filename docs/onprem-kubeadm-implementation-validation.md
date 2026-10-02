# On-prem kubeadm implementation and verification

The subsequent real UE test results are tracked in
[Live UE validation](onprem-kubeadm-live-ue-validation.md). The initial
commissioning evidence below predates that follow-up; in particular, its
zero-UE snapshots and render checksum are historical, not the latest live state.

## Scope and current status

This report tracks `openspec/changes/replace-onprem-free5gc-runtime`.
The implementation targets the on-prem application and deployment path. Existing
OpenAI migration changes were already present before this work and remain owned
by that earlier change. Cloud deployment behavior is outside this migration.

Application and deployment implementation is partially complete. A generated
manifest or a passing unit test does not establish that a UE registered or that
a PDU session carried traffic. The new platform must not be cut over yet.

## Baseline evidence

Before implementation, these commands completed successfully:

| Command | Result |
| --- | --- |
| `python -m pytest backend/tests -q` | 23 passed; one existing Starlette/httpx deprecation warning |
| `npm test -- --run` in `frontend` | 14 test files, 198 tests passed |

The local toolchain provides Python, Node.js, Helm and kubectl. Existing kubeconfig
contexts include cloud and Docker Desktop entries; the repository-local
`.cache/onprem/kubeconfig` selects the old kind cluster. The `local` context points
to a remote Rancher endpoint, not a confirmed target for this migration. No
default-context deployment is authorized by these discoveries.

The user authorized automatic local connection setup. A dedicated KVM lab is
being commissioned in WSL Ubuntu: one control-plane and three workers on
`192.168.240.11` through `.14`, with disks, credentials and dedicated kubeconfig
under ignored `.cache/kubeadm-lab/` on D:. All four guests are SSH-reachable;
Ubuntu 22.04.5 with generic kernel `5.15.0-191-generic` was observed on the
control-plane. This is a multi-VM lab, not four independent physical machines.
Existing cloud and kind contexts are not deployment targets. Independent live
read-back now confirms all four nodes joined kubeadm Kubernetes `v1.34.12`, with
containerd `2.2.1` and the expected addresses. All four nodes are now `Ready` and
the dedicated API `/readyz` returns `ok`. Flannel and Multus are each 4/4 ready.
All 21 Deployments and MongoDB are ready; four UPFs are 2/2 ready. Independent
`nr-cli` checks confirmed all four gNBs have NGAP established with distinct IDs
1 through 4. Eight host-admin network-namespace probes verified gNB-to-AMF N2
and gNB-to-respective-UPF N3 reachability; these are not UE/TUN probes.
The UPF guest reports `gtp5g 0.9.14` installed and loaded.
The dedicated kubeconfig is `.cache/kubeadm-lab/kubeconfig`, context
`cityverse-kubeadm-lab`, with API access through `https://127.0.0.1:16443`.
No default kubeconfig is replaced. The local relay and WSL guests must be running
for this endpoint to be reachable.
The initial kubelet conffile prompt failure was repaired noninteractively; all
four package audits are clean and the bootstrap regression test passes.
These checks remain **not yet verified**:

- Complete fail-closed platform preflight, including every missing-condition test
  and the remaining external N6 gateway configuration.
- Safe automatic subscriber drift repair (initial provisioning and independent
  1000-subscriber database read-back are now complete).
- AMF registration, SMF session and UPF tunnel observation.
- Per-UE TUN-to-N6 traffic and the 60-second stability window.
- Live gates at 1, 10, 100, 500 and 1000 UEs.
- Database backup/restore, runtime cutover and rollback rehearsal.

Consequently, legacy kind and on-prem runtime assets must remain available until
the approved live migration gates pass. Their presence is not continued support
for kind in the new runtime.

## Implementation clarifications

- UERANSIM multi-UE processes cannot append additional UEs to a running `-n`
  group. Launch workloads may therefore be smaller than 250 UEs to implement
  registration batches. Immutable credential groups and launch workloads are
  distinct; SUPI ownership must remain unique across both.
- The official Helm v4.2.2 tag resolves to
  `0d0b4b392bbb1b099acb9a1b37c39e0647ff6d4c`. Its Multus SMF template has hardcoded
  topology. Project-owned additional SMF/UPF manifests are required to express
  the approved topology while leaving upstream templates untouched.
- Per-slice registered counts require joining registered SUPIs to their active
  allocation and session evidence. An allowed S-NSSAI list does not prove a UE
  established a session on that slice.

## Completion rule

OpenSpec tasks are checked only when all acceptance clauses for that task have
evidence. Source code completion and offline tests are recorded separately from
live deployment acceptance. Missing evidence remains a blocker, never a
synthetic success.

## Application verification

The new on-prem UI has been exercised in a real headless Chromium browser against
the local backend, using ports 15173 and 18080 with Kubernetes execution disabled.
The following behavior was observed:

- Four separate slice inputs render with integer counts.
- A total of 1000 is accepted locally; 1001, negative and fractional counts disable submission.
- All-zero submission reaches the backend (HTTP 202), then reports
  `verification_unavailable` when the runtime evidence adapters are absent.
- Missing registered/session/traffic observations display as unavailable rather
  than copying requested counts.
- The NF learning view remains reachable and no JavaScript page exceptions occurred.
- Browser network disconnection shows a stale-observation warning; reconnecting
  restores polling and clears that warning without inventing new evidence.

Local browser artifacts are in `.tmp/onprem-acceptance/` (not versioned). These
exercise API/UI wiring, not physical UE or PDU-session acceptance.

The new live gate runner is `scripts/onprem/run_ue_acceptance.py`. Its default mode
only reads `/api/onprem/ue`; it saved an unavailable-evidence snapshot successfully.
`--execute` explicitly requests the sequential live gates and requires actual
per-UE evidence. A completed run leaves the last workload running and preserves
observation artifacts for review.

## Deployment evidence and limitations

The initial commissioning render contains 95 resources and 21 Deployments. Its Windows
file-byte SHA256 is `cdfce2e0c8ee3931f6f643983732517c5957031e53a95a4d2b258bf93aa201c6`;
the renderer reports normalized-LF text SHA256
`79d3e8dd025c9bde6074727e606596edbd0188bca76d0b4dde24a58c71eeeb03`.
The upstream revision and chart tree are verified before rendering; supported
values and project-owned supplementary manifests leave upstream files unchanged.
Deployment/StatefulSet container and init-container images are digest-pinned.

`count_yaml_documents.py` and `detect_crd.py` counted and parsed all 95 resources
with zero parse errors, including 10 Multus NAD resources. `kubeconform` with
Kubernetes 1.34.0 schemas and the CRDs-catalog schema source accepted all 95:
zero invalid resources, errors or skips. The NAD `spec.config` string contract
was checked against the [official Multus CRD](https://raw.githubusercontent.com/k8snetworkplumbingwg/multus-cni/v4.2.2/deployments/multus-daemonset-thick.yml).
`yamllint` is unavailable, so style lint was skipped. Independent server-side
dry-run against the dedicated context accepted all 95 resources, including NADs.
Existing unrelated contexts were not used as fallbacks. Admission success does
not prove protocol or traffic behavior. Kernel, physical network,
storage and NF protocol behavior still require the target kubeadm cluster.
The upstream AMF chart lacks a rollout strategy override; because its N2 IP is
fixed, an upgrade needs controlled stop/recreate rather than default surge rollout.

Independent review also corrected duplicate AMF configuration keys and replaced
the upstream NSSF's hardcoded legacy slice mappings with a project-owned NSSF
manifest using the official image. Eight unpinned upstream Helm test-hook Pods
are excluded with `--skip-tests`; the upstream `helm test` hooks must not be run.
Validation now covers embedded YAML duplicate keys and every supported Pod kind's
container image digest. Eleven platform unit tests and one bootstrap regression
test pass, including namespace composition, wrong-interface route rejection,
private service/storage checks and mounted-configuration checksum coverage.

The renderer now assigns the intended namespace to upstream namespaced resources
and rejects conflicting namespaces. Apply still requires the documented explicit
context and namespace. Preflight reports route and cross-Pod
reachability checks as pending and the overall result as incomplete; listing a
route table alone is not accepted as connectivity evidence. Upstream demonstration
TLS material and target NF configuration still require site commissioning.

## Remaining implementation work

- A native UPF collector now reads Linux gtp5g PDR/FAR state through generic
  netlink. Its 32 offline tests pass. All four actual exporters returned available
  with zero sessions and residuals. Active UE rules have not yet been observed.
- Native AMF/SMF OAM normalization, a bulk MongoDB reader and an in-process
  collection coordinator are implemented. The offline 1000-UE fixture exercises
  20 Pods with 40 kubectl exec calls and at most eight workers. This does not
  establish actual throughput or freshness at 1000 live UEs.
- Subscriber API behavior was checked against the pinned WebConsole source.
  Provisioning uses list membership (an absent GET can return HTTP 200), supplies
  required GPSI data and verifies managed fields. Existing drift is rejected:
  the upstream update route can overwrite live AKA sequence state. Safe automatic
  drift repair remains unimplemented. Real login and independent database
  read-back are complete; NF context release still needs integration validation.
- Live rollback, cutover, kind/legacy removal and capacity gates remain pending.
- Independent review found that the pinned SMF exposes health, an individual
  context lookup and configured user-plane topology, but no complete active
  session inventory. The native adapter now probes actual SMF availability and
  retains known context references across restarts. Known
  references alone cannot prove absence of unknown orphan contexts. Global
  zero/cleanup acceptance must remain unavailable without complete inventory;
  a read-only SMF instrumentation option has been raised with the user and has
  not been implemented or authorized yet.

Independent adversarial review found and prompted regression fixes for reused
Pod/TUN identities, wrong N6 destinations, stale generation rows and boolean
values masquerading as numeric protocol proof. These negative cases are necessary
checks; their passing result does not prove the positive real-network path.

## Application test results after review fixes

| Verification | Result |
| --- | --- |
| Backend and acceptance runner: `python -m pytest backend/tests scripts/onprem/tests/test_ue_acceptance.py -q` | 120 passed (73 backend + 47 runner); one existing deprecation warning |
| Current development rerun: `python -m pytest backend/tests scripts/onprem/tests -q` | 199 passed; one existing deprecation warning |
| Frontend: `npm test -- --run` | 15 files, 211 passed |
| Frontend: `npm run build` | TypeScript and Vite build passed |
| Offline cloud regression, independently run with socket connections blocked | 40 passed across scenario environment, app error shapes and gNB mapping |
| Real browser against local API with `CITYVERSE_ONPREM_RUNTIME=kubeadm` | Input validation, zero submission, unavailable evidence and learning navigation passed |
| kubeadm selector read-back | health/runtime/free5gc/metrics use the UE controller and correctly report missing evidence |

The scenario-to-test mapping is in `docs/onprem-kubeadm-test-matrix.md`.
Unchecked OpenSpec tasks include partially implemented items whose full acceptance
conditions still require real cluster evidence.

## Subscriber commissioning evidence

The live pool contains 1000 unique managed SUPIs. All 1000 actual WebConsole
profile GETs matched the four-slice profile. A strict GET-only provisioning
verification (fresh bounded-parallel profile reads, live aggregate list reads,
and an adapter rejecting every write) returned `verifiedCount=1000` and
`changed=0`. The independent MongoDB reader confirmed runtime credentials and
all four slices for all 1000 identities. The managed content checksum is
`67c98abc706514d687ffc4499a0e1061e662e3b927f58aeeef07943ecf72e089`.

Two earlier provisioning calls did not complete and were not recorded as
successful runs. The first failure's precise stage was not retained. Existing
data was preserved and independently verified before one controlled resume.
The second failure was a transport failure on the final aggregate subscriber GET; a
bounded read measured 9.031 seconds, close to the original 10-second limit. Only
that GET now has a 30-second timeout; writes are not automatically retried.
The final proof is `.cache/kubeadm-lab/subscriber-verification.json`.

This is subscription readiness, not 1000 UE registrations or PDU sessions.
No UE intent has been submitted during this commissioning phase. The temporary
subscriber port forwards were stopped after verification.

## Final read-only integration check

The unmodified native backend launcher was exercised against the dedicated live
cluster with mutations disabled. Health reported `configured=true` and
`mutationsEnabled=false`, but correctly remained degraded with
`verification_unavailable`: the SMF has no complete session inventory, so zero
session completion cannot be verified. No UE intent was submitted.

The independent snapshot recorded four NGAP-associated gNBs, 1000 verified
subscriber credentials, and four available native UPF exporters with zero
observed sessions or residuals. Those empty UPF observations do not establish
the absence of unknown SMF contexts. Evidence is retained in
`.cache/kubeadm-lab/native-readonly-smoke.json`. Test backend and port-forward
processes were stopped; the four VMs and dedicated API relay remain running.

Live network checks also verified SMF N4 reachability to all four UPFs and each
UPF's N6 reachability to its corresponding local endpoint. Two interface-bound
cross-slice probes received no replies. These are infrastructure checks, not
UE/TUN traffic or general security-isolation proof; Flannel does not enforce
NetworkPolicy and Multus traffic needs separate isolation controls.

## Live gate runner safeguards

`scripts/onprem/run_ue_acceptance.py` is read-only unless `--execute` is supplied.
An execution additionally requires an already observed, fresh `established` or
`stopped` generation from the configured kubeadm runtime. The initial
`not_configured` state cannot authorize any POST. A first verified baseline must
therefore be established through the runtime commissioning procedure before
running the capacity gates.

The runner checks exact aggregate and per-slice counts, every UE identity,
slice-specific UPF and usable `/21` address, unique Pod/TUN pairs, complete source
metadata, backend errors, and the backend's 60-second stable window. Aggregate
and per-UE timestamps must be timezone-aware, at most 15 seconds old and no more
than one second ahead of the runner's clock. Poll observations must advance
monotonically without a gap exceeding 15 seconds; the runner independently
observes another 60-second stable window. These checks validate the public
contract and cannot replace the independent NF/UPF collector or live traffic.

Offline adversarial coverage is available with
`python -m pytest scripts/onprem/tests/test_ue_acceptance.py -q`.
