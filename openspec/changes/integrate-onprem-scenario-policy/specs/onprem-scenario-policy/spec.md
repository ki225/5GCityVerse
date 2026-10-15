## ADDED Requirements

### Requirement: Shared scenario interface with runtime isolation
The system SHALL reuse the original scenario, strategy, topology, and AI interface through an on-prem runtime adapter while preserving cloud behavior. On-prem scenarios SHALL include concert, typhoon, accident, medical, and iot_surge with baseline citizens. Strategy labels SHALL distinguish no additional application policy from physical absence of slices or baseline QoS.

#### Scenario: Select several on-prem events
- **WHEN** a user selects multiple events and a strategy in on-prem mode
- **THEN** the shared interface SHALL submit an on-prem round contract and SHALL NOT reuse cloud population multipliers, custom QoS endpoints, or representative-UE metrics as native evidence

### Requirement: One persistent actual-UE fleet budget
The on-prem runtime SHALL own one persistent fleet of 0–50 online actual UEs independently from scenario rounds. Each online UE SHALL have a unique SUPI and fresh, identity-correlated AMF registration, SMF PDU session, S-NSSAI/DNN, PDU IP, and TUN evidence. A round SHALL assign a disjoint subset of that fleet to baseline citizens and selected events; it SHALL own those scenario bindings, traffic workers, and policy actions, but SHALL NOT own or normally tear down the UE registration or PDU session. The interface SHALL show online, assigned, and remaining fleet capacity separately. All on-prem mutation routes, compatibility routes, backend allocators, and AI actions SHALL enforce the 50-UE ceiling; capacity SHALL remain reserved until a guarded fleet retirement is verified, including during replacement.

#### Scenario: Two events share a slice
- **WHEN** typhoon and medical are selected together
- **THEN** their UE sets SHALL be disjoint and separately measurable despite both using URLLC

#### Scenario: Invalid or excessive allocation
- **WHEN** baseline plus events exceed 50 or contain fractional, negative, non-finite, or invalid counts
- **THEN** the backend SHALL reject the request without workload mutation, including requests bypassing the UI or originating from AI

#### Scenario: Zero workload
- **WHEN** all requested counts are zero
- **THEN** no new traffic workers, policies, or AI network actions SHALL start, and any prior round-owned bindings/resources SHALL enter verified round cleanup without implicitly resizing or tearing down the fleet

#### Scenario: Resize fleet to zero
- **WHEN** an explicit fleet intent requests zero online UEs
- **THEN** the controller SHALL stop admitting rounds, clean all round-owned traffic and policy resources, normally retire each exact fleet-owned UE/PDU/Pod identity with fresh release proof, and report zero only after the guarded retirement completes

#### Scenario: Reuse a fleet UE from scenario A in scenario B
- **WHEN** serial round A has completed round-resource cleanup and round B assigns the same online UE on the same S-NSSAI/DNN
- **THEN** round B SHALL record a new immutable scenario binding and SHALL require fresh correlated registration/PDU/IP/TUN evidence while retaining the UE generation and PDU identity; it SHALL NOT issue a scale request or represent old round evidence as current

#### Scenario: Reassign a fleet UE across slices
- **WHEN** a later round requests a different S-NSSAI or DNN for an online UE
- **THEN** the system SHALL perform and prove a real controlled PDU re-establishment before traffic or policy starts, or fail closed without relabelling the existing session

### Requirement: Durable serial round lifecycle
The system SHALL persist fleet identity references, round scenario assignments, policy actions, and round-owned resource identities. Lifecycle SHALL distinguish preflight, assigning_fleet, verifying_connectivity, measuring_baseline, applying_policy, verifying_policy, measuring_result, results_ready, cleaning, and completed; fleet resize has a separate provisioning/registering/establishing_pdu/retiring lifecycle and explicit no-policy skips SHALL be recorded. Execution outcome SHALL be independent from cleanup status. Completed SHALL require verified cleanup of round-owned traffic, policy, and bindings; results_ready SHALL NOT imply that cleanup, and neither state SHALL imply fleet UE/PDU release. Duplicate submissions SHALL be idempotent and conflicting starts SHALL be rejected rather than overlap rounds.

#### Scenario: Failed execution is successfully cleaned
- **WHEN** a failed or cancelled round releases its owned traffic, policy, and scenario-binding resources
- **THEN** cleanup SHALL be recorded as successful without changing the execution outcome to passed, the original failure evidence SHALL remain, and healthy fleet-owned UE/PDU sessions SHALL remain available for a later serial round

#### Scenario: Old or quarantined generation is discovered
- **WHEN** Gen186 or any stale, foreign, residual, or identity-mismatched UE/PDU/RAN evidence is observed during fleet verification or round admission
- **THEN** it SHALL NOT be adopted, auto-retired, counted online, or used as current evidence; fleet mutation and round start SHALL fail closed until the exact residual is cleared by the separately authorized, digest-pinned operator reconciliation while preserving its failed outcome and `normalGracefulTeardown=false`

### Requirement: One fresh identified observation contract
Backend, UI, and AI SHALL consume the same snapshot contract containing round ID, UE generation, policy revision, monotonic sequence, source timestamps, desired/observed counts, per-UE/session identities, measurements, action state, errors, and completeness. Missing values SHALL remain unknown rather than zero or fabricated current timestamps. Existing native freshness and 60-second connectivity stability requirements SHALL remain enforced; scenario measurements SHALL have complete identified windows.

#### Scenario: Evidence or decision belongs to an older revision
- **WHEN** observations or AI decisions are stale, superseded, partial, or bound to another round, UE/session, or policy revision
- **THEN** they SHALL NOT establish success or authorize execution, and the interface SHALL expose the last proven stage and missing evidence

### Requirement: Truthful loading and traffic presentation
Preparation, reconfiguration, and cleanup SHALL display actual lifecycle progress separately from network flow. Flow animation SHALL require fresh verified measured traffic, stop on stale/missing evidence, respect reduced motion, and never claim individual packet timing. Requested, API-accepted, kernel-installed, and effectVerified policy states SHALL be distinct.

#### Scenario: Policy accepted without measured effect
- **WHEN** an official API accepts a policy but installation or effect is unverified
- **THEN** the interface and AI SHALL report only the proven state and SHALL NOT display a completed effective adjustment

### Requirement: Guarded native capability enablement
Before enabling any policy actuator, the system SHALL pass a controlled one-UE official PCF N5 → existing SMF notification → PFCP → UPF capability experiment including create, effect, delete, and failure/rollback. Compatibility of the proposed official fixed gtp5g module with the kernel, go-upf/netlink ABI, observation, and rollback SHALL be proven before affected operations. A kernel lock fix SHALL NOT be treated as SMF UpdateQER support. Unsupported hot replacement, arbitrary rate/5QI/GBR or gate-control claims SHALL remain disabled.

#### Scenario: Module-global QoS setting would affect unknown consumers
- **WHEN** enabling or upgrading native QoS requires a module-global change
- **THEN** every host/network-namespace consumer SHALL be inventoried and dedicated-lab isolation or explicit authority over every affected workload SHALL be established; unknown/shared unauthorized consumers SHALL block the operation

#### Scenario: Capability test ends or fails
- **WHEN** a capability experiment completes or fails
- **THEN** pre-test global settings SHALL be restored and read back unless a separately approved compatible persistent rollout authorizes retention; known-scope SMF release alone SHALL NOT establish host isolation

### Requirement: Official owned policy execution and uncertainty handling
The AF adapter SHALL use trusted PCF configuration/discovery, exact SUPI/IP/DNN/S-NSSAI bindings, and official application-session routes. PCF SHALL invoke the existing SMF callback; the adapter SHALL NOT impersonate NF callbacks. Callback authenticity, replay handling, resource binding, internal reachability, and actual OAuth configuration SHALL be validated. Linux TC substitution, custom NF QoS endpoints, direct policy/authentication database writes, and automatic PDU reconnect fallback SHALL NOT be used to bypass missing capabilities.

#### Scenario: Policy create returns a resource URI
- **WHEN** creating an application session
- **THEN** intent, action ID, exact binding, fingerprint, baseline, and in-flight reservation SHALL be persisted before POST, and the returned URI SHALL be durably recorded immediately after response

#### Scenario: Create response is lost
- **WHEN** POST outcome is uncertain and no returned URI is known
- **THEN** only a separately proven official correlation mechanism SHALL reconcile ownership; absent such proof the action SHALL remain unknown and block blind retries, another create, new rounds, and cleanup success

### Requirement: Real measured policy effects
Traffic workers SHALL bind verified per-UE TUN/IP identities and distinct flows/receiver ports. Measurements SHALL distinguish offered and received throughput, loss, and labelled RTT. Ping SHALL NOT prove capacity. Effect verification SHALL correlate native namespace/interface/SEID/QER/QFI/rate evidence with N3/N6 receiver observations and an unchanged-UE control, keeping the recorded UERANSIM AMBR limiter above the tested cap. Tolerances, windows, allocation, and comparison workload SHALL be fixed before evaluating results.

#### Scenario: Throughput falls without localized enforcement proof
- **WHEN** receiver throughput changes but native enforcement correlation or the unchanged control is missing
- **THEN** the system SHALL NOT claim UPF QoS enforcement, guaranteed bandwidth, physical URLLC latency, or successful AI improvement

### Requirement: Capability-bounded real AI execution
Static and AI strategies SHALL use the same individually verified operation allowlist. Real OpenAI decisions SHALL record their source snapshot/revision and pass server-side schema, identity, budget, and capability validation. AI SHALL NOT select arbitrary URLs/callbacks, execute shell commands, change authentication, reset NFs, or exceed 50 UEs. Credentials SHALL remain server-side; model failures and valid no-ops SHALL be explicit.

#### Scenario: Unsupported or invalid model action
- **WHEN** AI proposes an unverified operation or violates a bound
- **THEN** execution SHALL be blocked without silent TC, reconnect, database, or deterministic-success fallback

### Requirement: Verified ownership-scoped cleanup and retirement
Round cleanup SHALL stop round-owned workers, revoke round-owned policies through official deletion, verify rule removal and baseline restoration, and release scenario bindings without normally deregistering fleet UEs or deleting fleet Pods. Explicit fleet resize, replacement, or shutdown SHALL use guarded retirement: ownership identities SHALL be retained before mutation, exact fleet-owned UEs SHALL be normally deregistered, and exact Pod UIDs SHALL be deleted only after fresh release proof. Residual or uncertain round resources SHALL block round completion; residual or uncertain fleet, old-generation, or retirement resources SHALL additionally block fleet mutation and the next round. Known-scope cleanup and retirement SHALL remain distinct from unsupported complete global SMF inventory.

#### Scenario: All round resources released but global inventory unavailable
- **WHEN** all persisted round-owned traffic, policy, and binding identities are proven released while the persistent fleet remains healthy and complete SMF inventory remains unavailable
- **THEN** round cleanup MAY be reported successful, but fleet release and global zero SHALL NOT be claimed

#### Scenario: Core is empty but dedicated RAN contexts remain
- **WHEN** UE Pods and known AMF/SMF/UPF resources are absent but a dedicated on-prem gNB still reports UE contexts, or its context observation is unavailable, stale, partial, or from a changed Pod/container epoch
- **THEN** native baseline and release verification SHALL remain blocked; all four dedicated slice gNBs SHALL have bounded, identity-fenced, fresh zero-context observations before another round or verified completion
- **AND** a Pod Ready condition or NGAP connection alone SHALL NOT establish empty RAN state; exceptional operator recovery SHALL retain the original failed/cancelled outcome and SHALL NOT count as a normal-cleanup E2E pass

### Requirement: Serial native end-to-end acceptance
Acceptance SHALL cover all 32 selections of the five events, including baseline-only, under three strategies for 96 serial real-network runs. Each run SHALL use documented valid allocations with positive representation for selected groups and total at most 50, real browser/API input, identified native fleet UE and traffic evidence, consistent UI/AI/backend snapshots, proven policy actions/effects where required, and normal round-resource cleanup while eligible healthy fleet UEs persist across runs. AI acceptance SHALL include actual model execution; offline tests SHALL NOT replace live native capability results.

#### Scenario: Boundary and fault validation
- **WHEN** validating acceptance
- **THEN** this user-authorized live campaign SHALL use at most 25 online UEs, including 0/1/25 boundaries; the application contract SHALL retain a 0–50 fleet budget, with 50 and rejection of 51 validated offline rather than by creating 50 live UEs. Tests SHALL also cover A-to-B same-slice reuse without UE/PDU recreation, cancellation with round-only cleanup, explicit resize-to-zero guarded retirement, cross-slice PDU re-establishment failure, Gen186/old-generation quarantine, malformed/sum-overflow counts, duplicates, restart, missing/stale/mismatched evidence, policy rejection/timeout, invalid AI actions, and cleanup failures, preserving raw evidence and failed attempts. Passing this campaign SHALL NOT promote untested 50-UE capacity.

#### Scenario: Required native capability is unavailable
- **WHEN** a strategy lacks a required verified operation or safe uncertainty recovery
- **THEN** its acceptance SHALL remain blocked rather than passed or silently downgraded, and changed scope SHALL require user approval
