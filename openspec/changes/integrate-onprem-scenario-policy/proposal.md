# Proposal: Integrate On-Prem Scenarios with Official PCF/SMF Policy Control

## Why

The validated on-prem runtime can register 50 distinct UEs, establish their PDU
sessions, verify real TUN traffic, and release the tested workload. It does not
yet connect the original cloud learning interface, scenario traffic, or an AI
policy executor to those native resources. Reusing the cloud counters, teaching
percentages, or custom SMF endpoint would not prove actual on-prem orchestration.

## What Changes

- Reuse the original scenario, strategy, topology, and AI interface through a
  runtime adapter; preserve cloud deployment and cloud behavior.
- **BREAKING**: on-prem application requests use actual UE counts from 0 to 50,
  with baseline citizens and all events sharing one non-overlapping budget.
  Retain the provisioned 1000-subscriber pool, not a 1000-UE concurrency claim.
- Add durable scenario rounds, event-to-SUPI allocation, native lifecycle
  reconciliation, real per-UE traffic measurements, and known-scope cleanup.
- Use official PCF Policy Authorization as an AF; let PCF notify SMF and SMF
  control UPF through PFCP. Do not reuse the cloud custom QoS endpoint, substitute
  Linux TC, write policy databases directly, or impersonate SMF callbacks.
- Gate every AI action on a live-verified capability. Initial support targets
  official creation/deletion of application policies; generic in-place rate
  modification is not assumed available in the pinned releases.
- Separate desired, API-accepted, kernel-installed, and effect-verified states.
  The UI and AI consume the same versioned, timestamped evidence.
- Show preparation, reconfiguration, and cleanup animations without suggesting
  that packets are flowing before fresh measured traffic exists.
- Validate all 32 selections of the five events under three strategies, plus
  count boundaries, cancellation, faults, stale evidence, and safe retries.

## Capabilities

### New Capabilities

- `onprem-scenario-policy`: shared scenario interface, bounded actual UE
  allocation, official policy execution, truthful observations, and E2E gates.

### Modified Capabilities

- None of the earlier runtime change's capabilities have been archived as a
  baseline. This change explicitly supersedes its application-facing 0–1000
  count contract with 0–50 for on-prem scenarios and compatible mutation routes.
  It does not mark the earlier 1000-UE live acceptance task complete.

## Impact

On-prem backend/API/WebSocket, shared frontend components and runtime adapter,
the UE controller, traffic/measurement workers, an official N5 AF adapter and
callback service, read-only QER/PFCP observation, and test tooling are affected.
Native gtp5g QoS enablement requires a guarded, reversible capability test.
The proposed compatibility gate evaluates official gtp5g v0.10.1, which contains
the upstream QER-update locking fix; it is not an already-approved or completed
upgrade. A source fork, new custom NF endpoint, or unsupported action is an
explicit blocker requiring a separate decision.

## Status

Design for user review, 2026-09-28. Source inspection and read-only runtime
checks are complete; no live QoS policy operation has been validated. The
previous 50-UE connectivity pass is not a QoS or AI orchestration pass.
