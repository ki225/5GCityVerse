# Design: Truthful On-Prem Scenario and Official Policy Orchestration

Status: user-approved; implementation and native capability validation in progress.
Live policy effects and the full scenario matrix remain unverified.
Date: 2026-09-28. User decisions: reuse the original cloud simulator UI,
actual total UE count adjustable from 0 to 50, and official PCF/SMF policy control.

## 1. Confirmed context and limits

The existing on-prem kubeadm runtime passed an unassisted 50-UE connectivity and
normal-stop cycle. See `docs/onprem-kubeadm-50ue-e2e.md`. Its evidence establishes
registration, PDU sessions, native UPF rules, and real TUN-bound replies, not
application throughput, native QoS enforcement, or AI policy effects.

The original UI has five events: concert/eMBB, typhoon/URLLC, accident/V2X,
medical/URLLC, and IoT surge/mMTC. Existing cloud population scales do not mean
one registered UE per user. On-prem currently bypasses that UI, rejects the
legacy scenario trigger, and reports unknown throughput rather than inventing it.

The selected path is an application-function adapter using official N5 Policy
Authorization. Linux TC substitution and the existing custom cloud SMF control
endpoint are rejected alternatives. Keeping AI advisory-only would not satisfy
the requested orchestration outcome.

### Capability evidence, not completion claims

| Area | Source/read-only finding | Design consequence |
|---|---|---|
| PCF N5 | App-session create/get/patch and POST delete routes exist | Use an AF adapter owning only its application sessions |
| New application policy | PCF can notify the existing SMF policy association; SMF has a CreateQER path | Candidate for a single-UE live capability gate, not yet proven |
| Existing flow rate update | Pinned SMF reuses existing QER; modification builder lacks UpdateQER | Do not enable generic rate PATCH as an AI action |
| Session-AMBR/default QoS update | Pinned SMF has an unimplemented datapath update | Do not advertise seamless session-AMBR or arbitrary 5QI control |
| UDR policy notification | PCF policy-data notification returns 501 | Do not promise WebConsole changes instantly update live sessions |
| Native enforcement | Installed gtp5g 0.9.14 has QoS disabled | Explicit guarded enablement and real effect tests are necessary |
| Existing kernel QER replacement | Source path returns while locks are held; client UpdateQER reaches that path | Block hot replacement; no hazardous live experiment on this node |
| Policy deletion | Official PCF deletion path notifies SMF asynchronously | Verify actual rule removal and traffic restoration before success |

No generic upgrade is assumed to solve these limits. A bounded source check of
official SMF v4.2.3 still lacked the relevant UpdateQER branch. Source candidates
are not proof of deployed compiled internals or actual packet treatment.

Official gtp5g v0.10.1 includes the lock-release fix in upstream PR #167. This
addresses the identified kernel defect, not the separate SMF policy-update
limitations. The proposed implementation must first validate its Linux-kernel,
go-upf/netlink ABI, observation, and rollback compatibility. No module upgrade
was performed at design time. The user subsequently approved implementation and
autonomous testing; compatibility/rollback evidence remains a prerequisite to
policy execution, not an assumption of policy correctness.

## 2. Architecture and ownership

```text
Shared scenario UI / topology / AI panel
                  |
       on-prem scenario-round API
                  |
       durable round + UE/policy ledger
          |                    |
    UE controller       bounded AF policy executor
          |                    |
     UERANSIM          official PCF N5 app-session API
          |                    |
      real TUN         PCF -> existing SMF callback
          |                    |
          +--------- UPF <- PFCP
                       |
                 N6 test receivers
                       |
         native evidence + measured traffic
                       |
       one versioned snapshot for UI and AI
```

Cloud remains on its existing adapter. Shared components receive explicit
runtime capabilities and observations; they do not infer on-prem measurements
from cloud teaching percentages or representative UE models.

Each round owns its UE allocation, traffic workers, application-session URIs,
policy revisions, measurement windows, and rollback journal. A round may use
multiple UE generations, but measurements from different identities or policy
revisions cannot be combined to claim a result. Core NFs and gNBs remain shared
infrastructure; ordinary rounds must not reset them to erase failures.

## 3. UE and scenario contract

- Baseline citizens and each selected event have non-negative integer UE counts.
  Their sum is the displayed total and must be at most 50; zero means no workload.
- A UE belongs to exactly one scenario group within a round. Typhoon and medical
  share a slice but retain separate SUPI ownership and measurements.
- Each logical user is one actual UERANSIM UE with a unique SUPI, registration,
  PDU/IP, and TUN identity. There is no population multiplier or representative
  UE conversion in on-prem mode.
- Every on-prem application mutation route, including compatibility UE routes
  and AI-triggered operations, enforces the same 50-UE ceiling. The existing
  subscriber pool remains provisioned; unused subscribers are not active UEs.
- The fleet controller reserves capacity until guarded fleet retirement is
  verified; old and replacement UEs cannot temporarily exceed the ceiling.
  Scenario rounds allocate disjoint subsets of the online fleet and own only
  their scenario bindings, traffic workers, and policy actions. Round
  transitions are serial and do not normally recreate registrations or PDUs.
- Duplicate submissions are idempotent. A conflicting start during preparation
or cleanup is rejected with a clear current-round response, not silently queued
as overlapping work. Cancellation transitions through verified cleanup of
round-owned traffic, policy, and bindings while healthy fleet UEs remain online.

## 4. Round lifecycle and shared observations

Round lifecycle: idle -> preflight -> assigning_fleet -> verifying_connectivity ->
measuring_baseline -> applying_policy -> verifying_policy -> measuring_result ->
results_ready -> cleaning -> completed. Fleet resize separately uses provisioning
-> registering -> establishing_pdu -> online -> retiring.

`results_ready` means measurement results are available, not that round-owned
resources are released. `completed` is emitted only after verified cleanup of
round-owned traffic, policy, and scenario bindings. Neither state implies UE or
PDU release. Cancellation also passes through round cleanup before a terminal
cancelled result can be declared.
Execution outcome (passed/failed/cancelled) and cleanup status are persisted
separately: successful cleanup cannot change a failed execution into a pass.

No-policy runs skip policy application explicitly. Zero-load runs do not start
traffic or ask AI to invent a network action. Failures expose failed, degraded,
or verification_unavailable with the last proven stage and residual resources.

Each snapshot includes round ID, UE generation, policy revision, monotonic
sequence, source timestamps, desired allocation, observed counts, per-UE/session
identity, measurements, action state, errors, and evidence completeness. Unknown
values remain null/unknown, not zero or a freshly invented timestamp.

The UI and AI use this same backend snapshot contract. A decision records the
snapshot and policy revision used; execution rejects a stale or superseded
decision. Existing native freshness and 60-second connectivity stability rules
are preserved. Scenario metrics require their own complete, identified window.

Preparation and cleanup use a subtle spinner/pulse and progress counts. Only
edges with fresh, verified measured traffic animate as flow. Stale or missing
observations stop flow animation. Animation represents observed activity, not
individual packet timing. Reduced-motion preference is respected.

## 5. Official policy execution and capability gate

The AF adapter discovers the correct PCF through trusted runtime configuration/
NRF and binds requests to the actual SUPI, UE IP, DNN, and S-NSSAI. It owns only
its created app-session URIs. PCF, not the adapter, invokes the SMF notification
URI belonging to the existing SM policy association.

The first implementation gate is one controlled UE:

1. Record pinned versions, baseline policy/rules, the native QoS switch, and
   receiver measurements; prove the managed scope is clean before starting.
   Validate the proposed official fixed module and rollback before permitting
   policy operations that could reach existing-QER replacement.
   Also inventory every consumer of the module across the host/network
   namespaces and establish dedicated-lab isolation or explicit authority over
   every affected workload. Unknown or shared consumers block the module-global
   operation; known-scope SMF cleanup alone does not establish host isolation.
2. Safely enable supported native gtp5g enforcement in a maintenance window,
   with an explicit restore record. The switch is module-global and affects all
   four UPFs on the guest, not only the test UE. This is not a TC policy and does
   not authorize a kernel fork.
3. Create one official PCF application policy using a real test-flow classifier
   and supported requested bitrate/media fields. Preserve the returned URI.
4. Correlate PCF/SMF processing, PFCP outcome, native PDR/QER/QFI and rate fields,
   plus independently measured UL/DL receiver behavior on that UE's TUN.
5. Delete the owned app session using the official POST `/{id}/delete` route;
   verify its rules are removed and baseline behavior restored.
6. Terminate the test UE normally and verify all owned resources are released.
   Restore and read back the pre-test module-global setting after the capability
   test or a failure. Retaining the new module/settings for subsequent rollout
   requires the approved compatibility/rollback package and maintenance decision.

Only an operation passing create, effect, delete, and failure/rollback checks is
eligible for the actuator capability manifest. Creating a new application policy
does not establish that arbitrary changes to an existing QoS flow work. Policy
replacement, overlap handling, and repeated updates require separate safe proof.

HTTP acceptance, an installed QER, and a measured effect are separate states.
Timeouts with uncertain outcomes trigger readback/reconciliation, never blind
POST retries. A kernel value without packet treatment is not an effect pass.

Before a create POST, persist its intent, action ID, exact UE binding, request
fingerprint, baseline, and in-flight ownership reservation. Persist the returned
app-session URI immediately after a successful response; the URI does not exist
locally before that response. A lost response requires a separately proven
official correlation/discovery mechanism. If none exists, mark the action
outcome unknown, block another create and the next round, and expose the pending
resource explicitly. Do not invent an idempotency guarantee, infer absence from
missing local records, or declare cleanup complete. Recovery from uncertain
creation is a capability gate, not an undocumented manual fallback.

The known existing-QER replacement hazard is prohibited. Unsupported hot rate
updates, arbitrary 5QI/GBR promises, and gate control remain disabled. A safe
policy replacement mechanism must be independently verified before AI can use
it repeatedly. Controlled PDU reconnection is not an automatic fallback:
official profile provisioning without authentication/SQN side effects has not
been established. Any required core fork or changed scope needs user approval.

## 6. Strategies and AI safety

- No additional policy: retain the four deployed slices/UPFs and baseline core
  policies, with no scenario-added AF policy. Label this accurately; it is not a
  claim that the physical network has no slicing or no baseline QoS.
- Static: apply a fixed profile using only verified official policy operations.
  UI shares or desired limits are not claims of reserved physical bandwidth.
- AI: provide fresh measured load, objectives, capabilities, and bounded budget
  to the configured OpenAI model. Require schema-valid actions from the same
  allowlist used by static mode; validate all fields server-side before execution.

AI cannot issue shell commands, choose arbitrary URLs or callback destinations,
write databases, fabricate NF identities, change subscriber authentication,
reset NFs, exceed 50 UEs, or execute an unverified policy operation. Credentials
remain server-side. Model-call failures are explicit; deterministic fallback must
not be described as successful AI orchestration. A valid no-op is allowed when
measurements do not justify a change.

The adapter provides a real callback service with fixed internal reachability.
Callback/request authenticity, replay handling, and owned resource binding are
verified. Honor the deployment's actual OAuth configuration; do not claim OAuth
protection when it is disabled or make the SBI publicly accessible.

## 7. Real traffic, comparison, and success criteria

Traffic workers start only after their exact UE's PDU/TUN/IP identity is verified.
They bind the correct source interface/IP and use distinct flow identifiers and
receiver ports, enabling per-UE and per-event attribution. Measurements report
offered and received throughput separately, packet loss, and clearly labelled
RTT rather than invented one-way delay. Ping proves reachability, not capacity.

UERANSIM has its own UE/session AMBR limiter and UL QoS-flow limitations. A
throughput decrease alone therefore does not locate enforcement at the UPF.
The capability experiment must keep the RAN-side limiter above the tested cap,
record that setting, and correlate native QER fields with N3/N6 observations and
an unchanged-UE control. Read-only QER collection must be scoped by network
namespace, interface index, SEID, and QER ID; PFCP success alone is insufficient.

Before strategy comparisons, calibrate safe offered load and measurement windows
on the actual lab. Freeze those settings, UE distribution, and seeds across
no-policy/static/AI trials. Publish requested caps separately from observed
rates. MBR enforcement is not a GBR guarantee, RAN scheduler implementation, or
proof of physical URLLC latency. Never require a fabricated AI improvement: an
unchanged or worse measured result is valid data and must be reported honestly.

Policy-effect tolerances and trial durations are fixed by the capability test
before comparison runs; they cannot be relaxed after seeing a failed result.
Raw receiver records and native snapshots accompany every aggregate.

## 8. Cleanup and E2E matrix

Stop traffic workers, revoke owned application policies, verify rule/baseline
restoration, deregister UEs, and delete exact owned Pod UIDs only after appropriate
native release proof. Known SUPIs, full SMF references, SEIDs/QERs, worker IDs,
and existing app-session URIs are captured before destructive mutation. Newly
created resource identifiers are durably recorded as soon as returned, with the
uncertain-create handling above. Cleanup cannot depend only on whatever happens
to remain visible afterward.

A completed round means all of that round's traffic, policy, and scenario-binding
resources are verified released. Fleet-owned UE registrations, PDU sessions,
TUNs, and Pods persist for reuse and are released only by explicit guarded fleet
resize, replacement, or shutdown.
The official SMF still lacks a complete global inventory; expose this separately
and never relabel known-scope cleanup as global zero. Residuals block the next
round. Failures remain in the audit record after recovery or retest.

### Operator release reconciliation for approved failed rounds

If normal cleanup is unsafe because the UE intent generation has changed without
a durable `ue_stop` receipt, the backend SHALL NOT retry normal teardown,
delete history, reset the ledger, or convert the failed execution into a pass.
An explicit offline operator reconciliation MAY complete the failed round only
when invoked with the exact expected round ID, failed generation, current
zero-intent generation, and digest-pinned operator release bundle identifiers.

The reconciliation is not a public API and does not broaden runtime authority.
It must run under the exclusive UE state lock, prove that the current zero intent
is unchanged before and after native collection, verify the archived original
SUPI/Pod UID/session lineage against the current failed round, require the
policy journal/quarantine to be quiet, and collect fresh native release evidence
through the configured native runtime release-proof path. Multiple SUPIs may
share one archived UERANSIM Pod UID; uniqueness is SUPI plus per-SUPI
session/TUN/PDU ownership, not one Pod per SUPI. Archived operator receipts may
corroborate official SMF/PCF/NF release actions, but they are not accepted as a
standalone proof boolean. Fresh original SMF context and PCF SM-policy absence
must be re-read by a strict read-only verifier before the ledger transition.

The recorded provenance SHALL be `operator_reconciliation`, with
`normalGracefulTeardown=false` and `globalInventoryClaim=false`. It SHALL NOT
fabricate a `ue_stop` or traffic cleanup receipt, claim normal shutdown, enable
policy/capacity gates, delete state, or alter the original execution error. The
final ledger transition is atomic and idempotent for the same pinned bundle
digest; incomplete, stale, changed, tampered, foreign-round, reused-identity,
active-UE, unresolved-policy, or maintenance/epoch-reservation evidence leaves
the failed cleaning round unchanged.

Acceptance includes 32 event selections (including baseline-only) x three
strategies = 96 serial real-network runs. Use documented valid allocations with
positive representation for selected groups and total at most 50. The current
live campaign is capped at 25 online UEs; 50 and rejection of 51 are contract-
tested offline. Exercise live 0, 1, and 25 boundaries; test duplicate/cancel/
restart, A-to-B same-slice reuse, explicit resize-to-zero retirement, cross-slice
PDU re-establishment failure, Gen186/old-generation quarantine, unavailable/
stale/mismatched evidence, policy rejection/timeout, AI invalid actions, and
round/fleet cleanup failure.

Every run checks resource baseline, actual form/API input, UE identities and
traffic, UI/AI/backend snapshot consistency, allowed policy execution and measured
effects, and normal end-of-round traffic/policy/binding cleanup without fleet UE/
PDU teardown. Offline mock tests cover faults; they
do not replace live native-policy or real-model E2E results. No strategy may be
reported passed if its required native capability is unsupported.

## 9. Delivery sequence (in progress; unchecked work is not acceptance)

1. Validate official policy capability on one UE and its cleanup; stop on gaps.
2. Implement the persistent 0–50 fleet and guarded retirement, round/identity
   ledger, fresh same-slice reuse checks, real traffic measurements, and shared
   observation contract.
3. Connect the existing interface with honest lifecycle animations.
4. Integrate verified official actions and bounded real-model AI execution.
5. Run the serial matrix, fix defects within the approved scope, rerun failures,
   preserve evidence, and leave the workload clean.

## Source references

- [Pinned official PCF N5 routes](https://github.com/free5gc/pcf/blob/df6c0daacbc7fe5f610f19665e169f013eb05721/internal/sbi/api_policyauthorization.go)
- [Pinned PCF policy creation/deletion](https://github.com/free5gc/pcf/blob/df6c0daacbc7fe5f610f19665e169f013eb05721/internal/sbi/processor/policyauthorization.go)
- [Pinned SMF policy callback](https://github.com/free5gc/smf/blob/2232d2992f204207e58830ac8ee55bf0cd832f92/internal/sbi/processor/notifier.go)
- [Pinned SMF PFCP builder](https://github.com/free5gc/smf/blob/2232d2992f204207e58830ac8ee55bf0cd832f92/internal/pfcp/message/build.go)
- [Pinned SMF QoS datapath handling](https://github.com/free5gc/smf/blob/2232d2992f204207e58830ac8ee55bf0cd832f92/internal/context/datapath.go)
- [Pinned native QER replacement path](https://github.com/free5gc/gtp5g/blob/3b9166f29812b9613447225d10beb28ef087cf4c/src/genl/genl_qer.c)
- [Official gtp5g v0.10.1 release](https://github.com/free5gc/gtp5g/releases/tag/v0.10.1)
- [Official QER locking fix, PR 167](https://github.com/free5gc/gtp5g/pull/167)
- [UERANSIM GTP and rate limiting](https://github.com/aligungr/UERANSIM/blob/v3.2.7/src/gnb/gtp/task.cpp)

These references establish source-level behavior only. Live capability results,
compiled-image correspondence, and actual enforcement remain separate gates.
