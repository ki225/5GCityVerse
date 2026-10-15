# Delta for On-Prem Network Dataplane Performance

## Purpose

Define a truthful, isolated method to observe the on-prem packet path, configure
and read back KVM virtio multiqueue capability, and accept performance changes
only from complete controlled live evidence.

## ADDED Requirements

### Requirement: Preserve functional traffic acceptance

The system SHALL preserve the existing on-prem functional traffic profile,
including its 10 Mbps per-direction ceiling, single-stream behavior, 1200-byte
UDP datagrams, no-GSO condition, identity checks, and pass/fail semantics. The
new throughput profile MUST have a distinct name, schema, artifacts, execution
path, and result state, and MUST NOT satisfy or replace functional acceptance.

#### Scenario: Throughput run completes while functional acceptance fails

- **GIVEN** a network-throughput run has complete receiver results
- **WHEN** the unchanged functional traffic acceptance fails
- **THEN** the system SHALL preserve the throughput artifact for diagnosis
- **AND** it MUST NOT promote the network change or report the on-prem acceptance as passed

#### Scenario: Functional artifact is submitted as throughput evidence

- **WHEN** an artifact from the 10 Mbps functional profile is evaluated as a network-throughput run
- **THEN** schema/profile validation SHALL reject it without deriving a performance claim

### Requirement: Collect read-only packet-path telemetry

For each throughput measurement the system SHALL collect epoch-correlated raw
before/after observations for QEMU virtio configuration, guest RX/TX queue
inventory, supported ethtool capabilities/counters, interrupts, softirqs,
softnet drops/time-squeeze, UDP counters, link counters, per-CPU usage, relevant
cgroup CPU statistics, receiver traffic, PDU/session identity, and cleanup. The
collector MUST NOT change sysctl, device offloads, rings, channels, flow hashes,
sysfs queue masks, IRQ affinity, CNI, routes, MTU, or workload state.

#### Scenario: Optional ethtool query is unsupported

- **WHEN** the target driver rejects an optional read-only ethtool query
- **THEN** the artifact SHALL record the exact command, exit status, stderr, and `unsupported` value
- **AND** it SHALL NOT invent a zero value or claim the queried capability is active

#### Scenario: Required evidence is absent or from another epoch

- **WHEN** queue readback, receiver outcome, drop counters, identity, timing, or cleanup evidence is missing, stale, or belongs to another VM/interface epoch
- **THEN** the run MUST be marked `incomplete`
- **AND** it MUST NOT contribute to an A/B median or improvement claim

### Requirement: Render bounded virtio multiqueue configuration

The KVM lab inventory SHALL support an explicit virtio queue count for targeted
lab NICs. The renderer MUST default an absent value to the current one-queue
baseline, MUST accept only positive integers no larger than the target VM vCPU
count, and MUST render internally consistent QEMU frontend and backend
multiqueue parameters in a deterministic inspectable artifact.

#### Scenario: Render a two-queue UPF lab NIC

- **GIVEN** the UPF VM has two vCPUs and its targeted NIC requests two queues
- **WHEN** the KVM command is rendered
- **THEN** the QEMU frontend and backend SHALL both contain the matching multiqueue configuration
- **AND** the render artifact SHALL identify the VM, NIC, vCPU count, and requested queue count

#### Scenario: Queue count exceeds guest vCPU count

- **WHEN** inventory requests more queues than the target VM has vCPUs
- **THEN** validation MUST fail before QEMU starts
- **AND** the renderer MUST NOT silently clamp or fall back to one queue

### Requirement: Fail closed on multiqueue capability readback

Before a run is labelled multiqueue, the system MUST correlate the inventory
request, rendered QEMU arguments, live QEMU device configuration, and guest RX
and TX queue directories for the same VM/interface epoch. Any missing, partial,
stale, or inconsistent observation SHALL produce `capability_unavailable` and
MUST block the multiqueue benchmark case.

#### Scenario: QEMU requests two queues but the guest exposes one

- **GIVEN** inventory and live QEMU configuration request two queues
- **WHEN** the targeted guest interface exposes only one RX or TX queue
- **THEN** capability readback MUST return `capability_unavailable`
- **AND** the system SHALL NOT run or label the case as an effective two-queue configuration

### Requirement: Produce controlled live A/B evidence

The evaluator SHALL compare the one-queue baseline with the proposed queue count
using at least three complete live repetitions per case. Image, kernel, QEMU,
vCPU, memory, CNI, MTU, offload flags, workload/session identities, flow count,
packet size, offered rate, duration, warm-up, and measurement window MUST remain
fixed. The evaluator SHALL report receiver goodput and CPU per delivered packet,
and SHALL gate the result on loss, p99 latency, kernel drops, PDU/session health,
cleanup, and unchanged functional acceptance.

#### Scenario: A/B inputs differ beyond queue count

- **WHEN** any frozen input or workload/session identity differs between A and B
- **THEN** the comparison MUST be marked invalid
- **AND** it MUST NOT produce an improvement or regression claim

#### Scenario: A/B result meets the proposed improvement threshold

- **GIVEN** both cases have at least three complete repetitions and all non-regression gates pass
- **WHEN** median receiver goodput improves by at least 15% at a non-capped offered load, or median CPU per delivered packet falls by at least 15% at equivalent goodput
- **THEN** the evaluator MAY report `improvement_proven`
- **AND** it SHALL include raw artifact references, sample counts, medians, deltas, and configuration hashes

#### Scenario: Complete A/B result is below threshold

- **WHEN** a valid complete comparison does not meet either improvement threshold
- **THEN** the evaluator SHALL report `no_improvement` or `regression` as applicable
- **AND** it MUST preserve the complete evidence without promoting multiqueue as the default

### Requirement: Claims SHALL NOT exceed live evidence

The system and project documentation MUST distinguish `configured`, `read_back`,
`benchmark_complete`, and `improvement_proven`. Offline tests, rendered settings,
guest queue presence, sender throughput, ping success, FRU-Lab measurements, or
an incomplete local run MUST NOT be described as a 5GCityVerse performance gain.
RSS, RPS/RFS/XPS, GSO/GRO, socket-buffer, ring, MTU, CPU-affinity, and backlog
tuning SHALL remain proposed and disabled unless a later approved change provides
its own capability readback and controlled live evidence.

#### Scenario: Configuration and offline tests pass without a live A/B run

- **GIVEN** multiqueue rendering and offline tests pass
- **AND** no complete live A/B evidence exists
- **WHEN** status or documentation is generated
- **THEN** it SHALL report at most `configured` or `read_back`
- **AND** it MUST NOT claim higher throughput, lower loss/latency/CPU, or effective network optimization

