# Proposal: Optimize On-Prem Network Dataplane

## Status

Proposed on 2026-10-05. No implementation or live throughput result is claimed by
this change. The current functional traffic acceptance remains the authoritative
gate until the proposed work is implemented and measured on the kubeadm KVM lab.

## Why

The current on-prem KVM definition exposes one queue per `virtio-net-pci` device,
while four UPFs and their kernel/user-plane work share the two-vCPU UPF VM. The
repository also lacks one repeatable packet-path capture that correlates guest
queue counts, IRQ/softirq distribution, kernel drops, UDP counters, interface
counters, container throttling, and receiver goodput. Consequently, a sender rate
or a successful UE ping cannot identify the saturated layer or prove that a
queue/offload setting improved the real N3/N6 path.

The existing scenario acceptance intentionally uses single-stream, no-GSO UDP and
caps offered traffic at 10 Mbps per direction. It verifies function and policy;
it is not a capacity benchmark. Replacing that profile would destroy the existing
comparison baseline. This change therefore adds an independent throughput
profile and first proves the observability and KVM queue foundation needed for
later RSS, RPS, GSO/GRO, socket, and backlog experiments.

## What Changes

- Preserve the existing 10 Mbps, single-stream, no-GSO functional traffic
  acceptance and its pass/fail meaning.
- Add a separately named on-prem network-throughput profile whose evidence and
  result storage cannot be confused with functional acceptance.
- Add a read-only before/after telemetry capture for queue capabilities, queue
  counters, IRQ/softirq activity, kernel network drops, UDP errors, interface
  counters, CPU use/throttling, and receiver-side traffic results.
- Make KVM virtio network queue count explicit and renderable from inventory,
  bounded by guest vCPU count; retain a single-queue baseline for A/B comparison.
- Fail closed when configured multiqueue capability cannot be read back from the
  QEMU definition and guest, or when required evidence is unavailable/stale.
- Require controlled live A/B evidence before reporting any performance gain.
- Record proposed later experiments without enabling RSS, RPS/RFS/XPS, GSO/GRO,
  socket-buffer, ring-size, MTU, CPU-affinity, or `netdev_max_backlog` tuning in
  this first phase.

## Capabilities

### New Capabilities

- `onprem-network-dataplane-performance`: defines isolation of the functional and
  throughput profiles, read-only packet-path evidence, virtio multiqueue
  rendering/readback, controlled A/B evaluation, and truthful result claims.

### Modified Capabilities

- None. The existing on-prem scenario and session acceptance contracts remain
  unchanged.

## Impact

The proposed implementation affects only the on-prem KVM lab inventory/rendering,
read-only network evidence collection, throughput benchmark tooling, tests, and
on-prem validation notes. It may restart lab VMs only during an explicitly run
live A/B campaign because queue topology is a VM device property. EKS, cloud
adapters, production host networking, free5GC protocol behavior, subscriber
allocation, and the existing functional traffic profile are outside its behavior
change.

## Breaking Changes

None. A missing multiqueue or telemetry capability blocks only the new throughput
profile and performance claims; it does not redefine an existing functional pass.

## Rollback

- Render the existing one-queue virtio definition from the saved baseline
  inventory and recreate only the dedicated KVM lab VMs.
- Restore the baseline inventory and retain the before/after artifacts, including
  failed runs.
- Do not change guest sysctl, offload, MTU, IRQ affinity, or CNI state during this
  phase, so no host or guest network tuning rollback is required.
- Re-run the unchanged functional acceptance after restoring the baseline.

## Out of Scope

- Enabling or tuning RSS, RPS, RFS, XPS, UDP GSO/GRO, socket receive buffers,
  NIC rings, jumbo MTU, CPU pinning, IRQ affinity, or kernel backlog limits.
- Porting FRU-Lab throughput results or assuming its 96-core measurements scale
  to the two-vCPU UPF VM.
- Adding gNB/N3 addresses, changing slice topology, or adopting changes reverted
  by FRU-Lab.
- Claiming a throughput, loss, latency, CPU, or packets-per-second improvement
  before a live controlled A/B run produces complete receiver-side evidence.

