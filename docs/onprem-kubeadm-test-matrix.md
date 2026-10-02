# On-prem replacement requirement / evidence matrix

Status refers to evidence collected during implementation, not deployment acceptance.
`Unit` means a local test exists for the stated condition. `Render` means generated
configuration was inspected/validated. Neither establishes a working radio/core/data
path. `Pending live` requirements remain release gates. The implementation must not
switch away from the old runtime until all live gates and rollback rehearsal pass.

## Reproducible local commands

```sh
python -m unittest discover -s infrastructure/onprem-kubeadm -p test_runtime.py -v
python infrastructure/onprem-kubeadm/runtime.py render --inventory infrastructure/onprem-kubeadm/inventory.example.json
kubeconform -strict -summary -ignore-missing-schemas artifacts/onprem-kubeadm/runtime.yaml
python -m pytest backend/tests/test_onprem_ue.py -q
```

Frontend: run the repository test runner against
`frontend/src/services/__tests__/onpremUe.test.tsx` from `frontend/`.
Root-agent integration verification records the exact command and final result.

## Platform / runtime

| Capability scenario | Local evidence | Live acceptance still required |
|---|---|---|
| platform: supported kubeadm cluster | explicit context and kubeadm-config preflight implemented | Run preflight with real inventory; record nodes/versions/roles |
| platform: reject kind/single-node | `test_unsupported_context_never_calls_cluster`; four distinct inventory roles checked | Inject single-node inventory against lab context and retain failure |
| platform: all prerequisites complete | Linux/containerd/Ready, Multus readiness, StorageClass, modules/NIC checks | Primary CNI, version skew, route correctness, SCTP across nodes |
| platform: missing gtp5g | host module check and required gtp5g-ready label | Unload/omit module on isolated test node and confirm preflight failure |
| platform: attachments isolated | render contains 10 NADs; per-slice N3/N6; AMF/SMF attachments | Record network-status, interface IPs and cross-Pod probes |
| platform: no suitable UPF node | UPF nodeSelector requires role plus gtp5g-ready | Remove eligible label; verify unschedulable/not ready |
| runtime: reproducible manifests | fresh clone; exact Git revision; two renders identical SHA | Rebuild in second clean environment with same inventory |
| runtime: reject upstream mutation | `test_modified_upstream_rejected`, `test_wrong_upstream_revision_rejected` | CI invocation with deliberately modified dependency tree |
| runtime: four slice sessions | four gNB/UPF configs, four SMF selection branches | One UE per slice with S-NSSAI, selected UPF and tunnel evidence |
| runtime: 1000 on one slice | four separate /21 pools rendered | Run all 1000 on each slice separately; no duplicate/out-of-pool IP |
| runtime: Mongo Pod recreated | StatefulSet persistent 10Gi claim rendered | Provision pool, replace Pod, verify subscriber count/content |
| runtime: no N4 association | runtime adapter required; Pod readiness explicitly insufficient | Block N4; UE launch must remain gated |

## Subscriber pool

| Scenario | Local evidence | Live acceptance still required |
|---|---|---|
| Initial 1000 unique subscribers | backend provisioning CLI and deterministic SUPI pool | Empty DB provision; read back exactly 1000 managed unique SUPIs |
| Reassign SUPI eMBB to V2X | all four subscription S-NSSAIs constructed | Release old contexts, reuse SUPI, verify new V2X session |
| Repeated provisioning | idempotent GET/POST/PUT/read-back implementation | Execute twice; compare SUPI set and managed-field checksum |
| Correct subscription drift | managed-field update path | Modify one subscriber, rerun and read back four slices |
| Status never exposes credentials | `test_manifest_secrets_are_mounted_not_embedded` | Scan API/WebSocket and logs; no K/OP/OPc; mounted Secret only |

## UE orchestration

| Scenario | Local evidence | Live acceptance still required |
|---|---|---|
| Accept eMBB=1000 | `test_exact_allocation_and_shards`, `test_cross_slice_and_total_boundary` | Actual 1000 registrations/PDU sessions |
| Reject total=1001 | `test_reject_invalid`, `test_api_invalid_request_preserves_generation`; frontend total test | Browser/API roundtrip preserves active generation |
| Scale all to zero | zero allocation exercised; backend cleanup path | No managed UE Pod, AMF context, SMF session or UPF tunnel remains |
| Exactly 637 UE | allocator/shard boundary tests | Unique 637 SUPIs across launch units <=250; exact remainder |
| 400/200/300/100 across slices | cross-slice allocation test | Exact per-slice core/session/tunnel counts |
| Repeat same target | `test_persistence_idempotency_concurrency` | Same generation and workload UIDs; no duplicate registration |
| New generation supersedes old | serialized persisted desired-state logic | Submit while registering; old workload cleanup and no stale success |
| gNB NGAP absent | fail-closed prerequisite/evidence path | Block N2 and prove no UE process launched |
| Backend restart during registration | `test_restart_does_not_reuse_completion` | Restart actual backend; reconcile live UIDs/SUPIs without duplicates |

## Session verification

| Scenario | Local evidence | Live acceptance still required |
|---|---|---|
| Complete per-UE evidence chain | `test_false_completion_is_rejected` plus correlation implementation | Query actual AMF/SMF/UPF; correlate SUPI/session/F-SEID/IP/slice |
| Registered with no PDU | invalid/incomplete evidence tests | Suppress session establishment; registered increments only |
| 1000 individual UE traffic probes | interface-bound probe implementation | Save 1000 request/reply records from real UE namespaces/TUNs |
| Backend synthetic success forbidden | source/identity checks; no observed counts inferred from desired | UE path failure with backend reachable; trafficVerified stays failed |
| 997/1000 remains partial | `test_997_is_not_1000`; frontend partial rendering test | Interrupt exactly three UE paths; show 997/1000 |
| Session disappears within 60 sec | `test_stability_requires_continuous_fresh_observations` | Interrupt session during window; reset timer |
| Adapter incompatible/unavailable | invalid-source/restart failure tests | Return unavailable/invalid AMF/SMF/UPF payload; fail closed |
| WebSocket source/time/stale generation | frontend out-of-order/reconnect tests | Live websocket from registering to session state, stale updates ignored |

## Migration

| Scenario | Local evidence | Live acceptance still required |
|---|---|---|
| EKS unchanged | new platform directory; no implicit context; EKS rejection test | Run baseline cloud regression suite; no EKS mutation |
| Missing rollback artifact blocks stop | no stop/install/cleanup command exposed by platform tool | Implement/verify complete backup manifest before stopping old runtime |
| Address collision blocks new data plane | isolated inventory documented | Collision detection against actual old interfaces/workloads required |
| Failed 500 gate blocks 1000/cutover | generation verifier has fail-closed status | Execute ordered gate runner and inject failure at 500 |
| Incomplete acceptance preserves old runtime | kind/legacy assets preserved | Confirm no cleanup action while any gate pending |
| Rollback after selector failure | rollback sequence documented | Stop new workloads, restore DB/manifests/selector; smoke test and record |

## Explicit remaining gaps

A dedicated four-node kubeadm lab is now available: all nodes Ready, four gNB
NGAP statuses true, four UPFs 2/2 Ready. These are infrastructure observations,
not completion of the live acceptance scenarios above. Complete native session
evidence, 1000-UE capacity, persistence/recovery and rollback remain separate gates.
Some preflight routing/version/CNI checks and migration collision/backup automation
still require implementation beyond the current read-only host checks. Retain these
as unchecked OpenSpec tasks. A passing unit test against fabricated fixture evidence
must never be recorded as a successful live PDU/traffic gate.

## Actual network preflight observations (2026-09-28)

Command: `wsl -d Ubuntu -u root -- python3 /mnt/d/projects/5GCityVerse/infrastructure/onprem-kubeadm/kvm_lab.py check-core-networks`.
The command enters existing container network namespaces through host-admin
`nsenter`; it changes no NF configuration, routes, firewalls or UE intent.

- N4: SMF source 172.22.4.10 selected n4 to each UPF .21–.24; all four tests had 2/2 replies.
- N6: each UPF selected n6/source 172.22.61–64.10 to its own .20 endpoint; all four tests had 2/2 replies.
- Representative cross-slice bound probes: eMBB gNB n3 → URLLC UPF 172.22.32.10 and eMBB UPF n6 → URLLC endpoint 172.22.62.20 both had 0/2 replies.
- The corresponding unbound route lookups selected eth0/default CNI gateways, not the slice interfaces. Alternative-route reachability was not tested.

Raw route/source/interface/reply evidence: ignored `.cache/kubeadm-lab/core-network-checks.json`.
This supports basic VLAN path checks only, not NetworkPolicy enforcement, exhaustive
cross-slice security isolation, PFCP lifecycle correlation, or UE/PDU traffic acceptance.
