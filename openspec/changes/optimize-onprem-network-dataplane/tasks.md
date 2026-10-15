# Tasks

Checked items have offline implementation and verification evidence. Unchecked
items remain pending. Offline completion does not establish a live performance
improvement. Existing 10 Mbps/no-GSO functional acceptance must remain green.

## 1. Baseline and Contracts — Main Verifier

- [x] 1.1 Freeze the current functional-traffic schema, 10 Mbps per-direction
  ceiling, 1200-byte/single-stream/no-GSO settings, and pass/fail fixtures; run
  its existing contract tests before and after every phase and show no diff in
  accepted behavior.
- [x] 1.2 Define separate `network-throughput` input/result schemas with run ID,
  immutable configuration hash, VM/interface epochs, raw artifact references,
  completeness, cleanup, and claim state; schema tests MUST reject functional
  artifacts as throughput evidence and the reverse.
- [x] 1.3 Map every requirement scenario in this change to a test or an explicit
  live command/evidence artifact, and validate the OpenSpec change strictly.

## 2. Read-Only Telemetry — Telemetry Subagent Scope

Safe file scope: add a new on-prem network telemetry module/CLI and focused test
files only. Do not edit KVM rendering, functional traffic workers, sysctl, CNI,
or documentation outside the final result note.

- [ ] 2.1 Implement bounded before/after capture for guest queue inventory,
  `ethtool` capability/counters, interrupts, softirqs, softnet, UDP, link, per-CPU,
  relevant cgroup `cpu.stat`, QEMU configuration, and receiver results; fixture
  tests MUST prove correct delta parsing and explicit unsupported values.
- [x] 2.2 Add evidence identity/freshness/completeness validation; negative tests
  MUST reject missing receiver/drop/queue evidence, mixed interface or VM epochs,
  fabricated zeroes, and timestamp substitution.
- [x] 2.3 Add a command allowlist/side-effect test proving telemetry cannot invoke
  write forms of sysctl/ethtool, write sysfs/affinity, or mutate Kubernetes/VM
  state; archive exact commands, exit codes, stdout, and stderr.

## 3. Virtio Multiqueue — KVM Subagent Scope

Safe file scope: on-prem KVM inventory/model/renderer and focused KVM tests only.
Do not edit telemetry, benchmark comparison, guest network tuning, or functional
traffic acceptance.

- [x] 3.1 Add an explicit lab NIC queue-count field with one-queue default and
  validation requiring a positive integer no larger than the target VM vCPU;
  boundary tests MUST cover absent, 1, 2, zero, fractional, negative, and
  greater-than-vCPU inputs.
- [x] 3.2 Render consistent QEMU virtio frontend/backend multiqueue arguments and a
  deterministic inspectable artifact; golden tests MUST preserve the current
  one-queue command and verify the two-queue UPF command without starting a VM.
- [x] 3.3 Implement live QEMU plus guest RX/TX queue readback correlated to the
  requested interface/epoch; negative tests MUST make missing, partial, stale, or
  mismatched readback return `capability_unavailable` without fallback claims.

## 4. Isolated Throughput Profile — Benchmark Subagent Scope

Safe file scope: add a new throughput runner/comparator and focused tests only.
Do not edit the existing scenario worker, functional traffic thresholds, KVM
renderer, or enable GSO/GRO/RSS/RPS/backlog tuning.

- [ ] 4.1 Implement an operator-run throughput profile that binds verified
  UE/session/TUN and N6 receiver identities, records offered/sent/received bps and
  pps, loss/reorder/labelled latency, uses unique run ownership, and verifies
  cleanup; integration fixtures MUST reject sender-only success and residuals.
- [x] 4.2 Implement A/B manifests that hold all inputs except queue count fixed;
  comparison tests MUST reject changed image/kernel/QEMU/vCPU/memory/CNI/MTU/
  offload/workload/flow/packet/window values and fewer than three complete runs
  per case.
- [x] 4.3 Implement median effect and non-regression evaluation: at least 15%
  receiver-goodput improvement at non-capped load or 15% lower CPU per delivered
  packet at equivalent goodput, with no regression in loss, p99 latency, kernel
  drops, PDU/session health, cleanup, or functional acceptance. Below-threshold
  results MUST be recorded as `no_improvement`, not success.

## 5. Integration and Independent Verification — Main Verifier

- [x] 5.1 Review subagent changes for file-scope compliance and independently run
  telemetry, KVM render/readback, throughput schema/comparator, functional
  regression, and full repository tests relevant to touched components; preserve
  commands and results.
- [ ] 5.2 On the dedicated lab, capture a complete one-queue baseline without
  changing network settings; verify raw counters, interface/VM epochs, real
  receiver traffic, PDU/session health, and zero owned residuals.
- [ ] 5.3 Recreate only the lab UPF VM with two virtio queues, fail closed unless
  QEMU and guest readback agree, then run at least three A and three B repetitions
  with the frozen workload and archive all valid/invalid attempts.
- [ ] 5.4 Re-run the unchanged functional acceptance after the B case and after
  rollback; a functional regression blocks promotion regardless of throughput.
- [ ] 5.5 Produce a result note recording network principle, exact change, raw
  artifact locations, configuration/readback/effect states, median outcome,
  drops/latency/CPU, limitations, failures, rollback, and whether evidence proves
  improvement, no improvement, regression, incomplete, or unavailable.

## 6. Later Work Gate — Main Verifier

- [ ] 6.1 Use measured queue/CPU/drop distribution to propose a separate OpenSpec
  change, if warranted, for exactly one of RSS, RPS/RFS/XPS, GSO/GRO, batching,
  socket buffers, ring/backlog, packet size/MTU, or CPU placement; no such tuning
  may be enabled or described as effective under this change.

## Offline verification record — 2026-10-06

- The pre-change functional/KVM baseline passed `174` tests and `5` subtests.
- The main verifier's focused post-change suite passed `273` tests and `20`
  subtests, including unchanged functional traffic, KVM rendering, telemetry,
  and A/B comparison contracts.
- The earlier broader on-prem suite reported `3912 passed, 68 skipped, 3
  failed` and `20` subtests. Two SQLite deadline failures passed on immediate
  isolated rerun. The capture-sidecar fixture was corrected to supply the
  renderer's pinned `install-tini` shape; its file suite passed `9/9`.
- Main-agent merged focus passed `379` tests and `24` subtests. The full
  on-prem rerun passed `3982` tests, `68` skipped and `24` subtests, with one
  deprecation warning. The operator coordinator was finalized during that run;
  the final KVM/operator/runner/assembler/telemetry/functional focus passed
  `141` tests and `24` subtests afterward.
- `verification-map.md` maps all 11 specification scenarios to offline tests
  and, where required, explicit live evidence. An earlier strict OpenSpec
  validation passed; the final rerun was unavailable because its CLI was not
  installed in this environment.
- Item 2.3 is complete offline: the read-only capture CLI and cross-VM bundle
  have exact command allowlists, immutable artifacts and negative tests. Item
  2.1 remains open for live two-side capture. The offline cross-VM bundle now
  binds a bounded RAN/UPF before/after pair to a native benchmark receiver
  result, validates its raw hash and measurement time bracket, and fails
  closed on missing or mismatched evidence.
- Item 4.1 remains open for a live UE/TUN-to-N6 run with an ownership registry
  created from verified run resources. Offline native session readback and
  read-only owned-resource cleanup producers now exist. A fixed-command
  lifecycle adapter retains exact exit status, stdout, stderr, epoch and
  timestamp, and the functional generator rejects mismatched native identity,
  source epochs and snapshot provenance. The operator UDP runner, A/B assembler
  and two-lane coordinator pass fixture tests. The coordinator now calls the
  concrete telemetry and throughput APIs with explicit inputs. Its functional
  traffic adapter uses the real collector/verifier and iperf worker with a
  fresh native guard around each direction. Before capture or traffic it
  requires a preallocated run ID in the owned-resource registry with exact
  epoch, identity and PFCP pin. The lifecycle bundle rejects incomplete
  cleanup or residuals. These contracts do not replace a live receiver or
  cleanup observation.
- The main verifier's later producer/generator/assembler integration focus
  passed `85` tests and `14` subtests. This is offline evidence only; it does
  not change the unchecked live benchmark or recovery items.
- The main verifier's combined telemetry, producer and operator focus passed
  `115` tests and `14` subtests after receiver bundle and lifecycle adapter
  changes. No live throughput result is inferred from this run.
- The main verifier's two-lane operator/benchmark/assembler/telemetry focus
  passed `59` tests. Offline recovery mask and no-NIC readback focus passed
  `12` tests and `11` subtests, while still forbidding startup authorization.
- A later broad run reported `4049 passed, 68 skipped, 1 failed` and `49`
  subtests. The unrelated commissioning `future_return` journal-fence case
  passed immediately alone, and its file passed `48/48`; this does not erase
  the broad-run failure. After receiver schema and lifecycle preflight
  hardening, the main verifier's affected-component focus passed `103` tests
  and `20` subtests.
- An independent review found and corrected the operator's missing telemetry
  `run_id` argument. The main verifier's final touched-component focus passed
  `177` tests and `31` subtests after this repair.
- Items 5.2–5.5 remain open. No VM was recreated, no live queue readback was
  collected, and no performance effect is claimed.

