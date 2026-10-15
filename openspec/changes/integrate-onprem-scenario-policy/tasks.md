Latest checkpoint171 (2026-10-01): browser-native calibration now checks the
same round/generation/sequence/revision/stage raw snapshot against topology DOM,
requires receiver-gated flow and loading/cleanup absence, and retains failed
receipts. Selected-scenario badge mismatch was fixed. Root independently ran
273 on-prem script tests, 344 frontend tests and a production build. These are
offline checks, not a fresh browser/UE E2E. A policy effect/restoration reducer
cannot yet be honest: trusted typed four-flow stage raw, UL/DL TEID lineage,
physical closure and predeclared numerical tolerances are missing. See
checkpoint171 in the status document and
policy-stage-traffic171-reducer-input-gap.md. No full-policy/E2E checkbox changes.

Historical checkpoint170 (2026-10-01): isolated default-OFF empty stage-owner schema
v1 and strict negative tests are present but not live-integrated. Independent
WSL schema suite passed30 including six external negatives; Windows related
suite passed109 with three symlink-permission skips. Historical rows remain
rejected, and malicious concurrent directory replacement is not established.
The Ubuntu audit found other interactive sessions/services and no safe
project-scoped memory reclaim; WSL remains about2.4GiB short of the four-VM
preflight gate. Ubuntu was not restarted, PID files were not moved, and no VM,
UE or N5 was launched. Pilot168 stays OFF. See checkpoint170 in the status
document, policy-stage-traffic170-schema-path-hardening.md and
wsl-memory-pid-runbook168.md. No full-policy/E2E checkbox changes.

Historical checkpoint169 (2026-10-01): entry168 is default-OFF and was not run.
The four dedicated KVM guests and API relay are down; stale/reused PID files and
insufficient WSL/host RAM block safe startup. Exact-owner/resource guard tests
passed9, but fresh Kubernetes absence and a new two-UE diagnostic remain pending.
Offline real-create/baseline/capture-to-stage integration exposed and repaired
a strict capture-process contract mismatch. Root focused tests passed100 and
full backend regression passed2655/62 skipped; this is not live N5, PFCP effect,
restoration or frontend matrix acceptance. Stage maintenance schema, trusted
producer and effect/recovery reducer remain incomplete; static/AI stay OFF.
See checkpoint169 in docs/onprem-scenario-policy-implementation.md and the
policy-stage-traffic168-process-contract.md / kvm-owner-guard168.md reports.
No full-policy/E2E checkbox changes.

Historical checkpoint168 (2026-10-01): fresh NOPOST two-UE pilot165 registered
and established PDU/connectivity evidence for both UEs, but its initial
commissioning native snapshot failed the original freshness gate before
baseline traffic-child reservation. Round176/sequence7274 completed failed,
cleanup verified, released1; independent readback verified successor zero177,
no managed UE Pods or owned forwards, and no traffic/capture/raw child.
N5 was not dispatched and no baseline throughput or policy effect passed.
The exact failed native source age was not retained by pilot165. A subsequent
bounded diagnostic passed94 focused offline tests and80 independent relevant
tests without changing the original bounds. The post-change backend suite
passed2626 tests/62 skipped; a fresh live test remains pending. Static/AI
remain OFF and live tests are at most25UE. See checkpoint168 in
docs/onprem-scenario-policy-implementation.md and pilot165-independent-release.md.
No full-policy/E2E checkbox changes.

Historical checkpoint164 (2026-09-30): recovery162 legitimately completed pilot148
cleanup. Independent readback confirms generation174/sequence7222 completed,
cleanup verified and released1, preserving executionOutcome failed. Normal
zero generation175, no managed UE Pods, original18 processes absent and eight
forwards gone were confirmed. Historical native release proof is not current
global SMF inventory. No N5/effect/E2E success is inferred. See checkpoint164
in docs/onprem-scenario-policy-implementation.md and recovery162-independent-acceptance.md.

Observation-outage watchdog regression/migration fixes passed83 independent
backend tests. First-native-preflight no-dispatch lifecycle implementation passed
root131 relevant tests; failed-parent integration remains in progress. No new
pilot has run. Public static/AI stay OFF; live tests remain at most25UE.
No full-policy/E2E checkbox changes.

Historical checkpoint149 (2026-09-30): actual pilot148 was BLOCKED in cleanup, not
released. Gen174/seq7218, round4fd9f637-55fc-4acb-b87e-470a4068d70c, failed at
first BatchTraffic native preflight before executor construction. Traffic had
been reserved; no joined hook/raw/checkpoint/capture exists. Parent guard_rejected
and traffic_unknown remain. Owner55726/controller/forwards are retained; no
current zero-resource or successful cleanup claim is made.

The new operator-physical-only-closure148-design.md is being implemented/tested,
not live-authorized. It requires exact handoff, a distinct atomic no-launch
barrier, actual process/socket absence, typed traffic/parent closure, then normal
UE cleanup. No fake historical marker, direct SQL release, measurement replay,
shared NF restart or clock change. Future no-dispatch lifecycle checkpoints do
not apply retrospectively to148. Isolated WSL/RAM tests are being prepared; no
live barrier/owner stop has occurred. Further scenarios wait for legitimate
cleanup; current live maximum remains25UE. No checkbox changes.

Historical checkpoint147 (2026-09-30): maturity144 passed root180/root108integration
and independent65 tests without timestamp rewriting, clock changes or relaxed15s
freshness. Actual pilot146 passed initial native/build/parent reservation, then
baseline.run failed before traffic-child reservation. Exact internal cause is
unknown; no batch-worker start or traffic-quality failure is claimed. Gen172/
seq7168 remains failed, with typed failed-NOPOST parent release, no traffic/capture
children or raw, and no N5 dispatch. Independent actual2UE release verified zero173,
known PCF/native/capture absence and no owner/forwards. Evidence:
pilot146-independent-release.json/.md and two-ue-pilot146-result.json.

Read-only time-sync diagnosis143 confirmed Windows Local CMOS/stratum0 and
unsynchronized, versus active timesyncd/NTP-synchronized core and UPF; daemon
statistics do not establish historical140 cause or absolute accuracy. No clocks
or services changed. Cache-only diagnostic147 refinement is in progress, with no
new UE attempt. Baseline/capture/effect/restoration and public capability remain
unaccepted; no task checkbox is changed.

Historical checkpoint143 (2026-09-30): actual diagnostic pilot140 failed before any
policy/traffic/capture reservation with commissioning.native_observation_expired
at policy builder line557. Gen170/seq7117 completed failed, cleanup verified;
independent actual release confirmed zero171, its actual2UE known PCF AM/SM
absence, empty native/capture resources and no owner/forwards/action reservations.
Evidence: two-ue-pilot140-result.json and pilot140-independent-release.json/.md.
Exit0 is normal owner shutdown, not experiment success; no checkbox changes.

Clock141 full-namespace read failed the unchanged262144-byte bound (388147 bytes).
Corrected exact3-Pod/10s probe142 actually observed positive current offsets:
core minimum lower bound+0.806043s, UPF+0.775944s over3samples/host, with local
wall-minus-monotonic differences−0.007893..+0.005275s. Same-node AMF/callback and
before/after identities were checked. clock-bounds142-root.json is current
evidence, not proof of140 historical cause. Time-sync diagnosis remains pending;
no clock correction, timestamp rewriting or freshness relaxation performed.
No baseline/capture/N5 effect/restoration capability is accepted by these results.

Historical checkpoint140 (2026-09-30): prepare-before-connectivity137 passed root134
regressions. Actual pilot138 still failed before policy/traffic/capture reservation;
native observation succeeded but safe code was unclassified. Decision age4.613s
plus invoke6.937s does not support the prior expiry diagnosis. Gen168/seq7061
completed failed with independently verified release and zero169. Diagnostics139
was initially rejected for path-resolution exception replacement; corrected safe
tracing passed root/peer15 tests (root1.00s). Exact diagnostic pilot140 is running,
not passed. No checkbox is changed.

Post-N5 measured traffic, trusted sealed-capture/socket/PFCP/native-rule evidence
composition, effect classification and restoration remain incomplete; see
`capture-effect-api-audit139.md` and `pfcp-reducer-audit140.md`. Existing reducers
are primitives, not complete effect proof. Public static/AI gates remain OFF;
current live maximum25UE. Accepted NONE114 is only zero+mMTC25+mixed25, not the
full matrix or AI/N5 acceptance. All prior failed evidence remains unchanged.

Historical checkpoint (2026-09-30): see implementation checkpoints116–136 in
`docs/onprem-scenario-policy-implementation.md`. The same-browser NONE run114
passed zero, concentrated-mMTC25 and mixed25 with independently audited receiver
evidence and known-scope cleanup. This is three cases, not the full six-case
capacity bundle, the96-case matrix, official rollback or AI acceptance.
PCF observation/capture image rollout is recorded separately from enforcement.
Traffic token cleanup and same-owner failed-NOPOST closure passed independent
offline review. The next exact2UE baseline/arm/cancel pilot remains incomplete:
startup128 used the wrong Python interpreter and failed before UE admission.
Subsequent actual2UE pilots130/132/134 each failed before policy reservation and
independently released their real UE/native resources. Original attempts remain
preserved. UPF observation routing and BusyBox receiver-tool compatibility are
fixed; duplicate pre-observation/decision-age handling remains under repair.
No unchecked gate is completed by those unit tests or that failed startup.
The user's current live-test maximum remains25UE; do not run50UE.

Historical checkpoint (2026-09-28): scope-limited native gate evidence is recorded in
`docs/onprem-scenario-policy-implementation.md`. Only individually evidenced gates
are checked below. Real NONE UI commissioning includes 0/1 UE, the complete
six-case candidate-five quiet bundle, and the independently audited ten-UE
concentrated-eMBB and mixed cases. These bounded
load checks do not promote verified admission or establish policy effects.
50-UE scenario execution, static/AI integration and the 96-case matrix remain open.
The user has limited the current test run to25 UE and cancelled50-UE testing.
The first25-UE attempt failed registration consistency, was cancelled via UI,
and subsequently reached verified known-scope cleanup; it is not a25-UE pass.
Subsequent generation94 reached25 real registrations/PDU sessions/connectivity
probes, but failed batch traffic and synchronization checks, then automatically
completed failed with all five known-scope release proofs. No25-UE six-case
capacity pass is claimed. The next bounded repair is specified in
`batch-launch-barrier-design.md`: pre-arm all directional workers before one
shared release; preserve workloads, thresholds, ownership and cleanup fences.
That repair is not yet accepted, and does not complete any unchecked gate below.

## 1. Review and native capability safety

- [ ] 1.1 Obtain written design review approval before implementation or live policy operations; record pinned compiled-image/source correspondence and unsupported operations.
- [x] 1.2 Validate official gtp5g v0.10.1 kernel/go-upf/netlink ABI, read-only observation, and rollback compatibility; do not treat its lock fix as SMF UpdateQER support.
- [x] 1.3 Inventory every module consumer and network namespace; require dedicated isolation or authority over all affected workloads before module-global QoS maintenance. Capture and restore/read back previous settings unless persistent rollout is separately approved.

## 2. One-UE official policy capability gate

- [x] 2.1 Prove official N5 application-session create, PCF-to-SMF notification, PFCP processing, and native PDR/QER/QFI installation for one correctly bound UE.
- [x] 2.2 Prove independent UL/DL receiver effects with RAN AMBR above the tested cap, N3/N6 evidence, an unchanged-UE control, and predeclared tolerances/windows.
- [ ] 2.3 Prove official deletion, rule removal, baseline restoration, normal UE release, failure rollback, and uncertain-create reconciliation; block unsupported operations without TC, custom endpoints, direct DB writes, synthetic callbacks, or automatic PDU reconnect fallback.

## 3. Persistent fleet, durable rounds, and the shared UE budget

- [ ] 3.1 Implement a persistent integer 0–50 online UE fleet, disjoint per-round baseline/event assignments, and separate online/assigned/remaining counts; enforce the same ceiling in UI, every on-prem mutation route, compatibility routes, and AI admission.
- [ ] 3.2 Reserve capacity through guarded fleet retirement, serialize rounds, persist fleet identities plus round bindings/action journals, and implement idempotent submissions and conflicting-start rejection. Same-slice A-to-B reuse requires fresh SUPI/registration/PDU/IP/TUN evidence without recreation; cross-slice reassignment requires proven PDU re-establishment or fails closed.
- [ ] 3.3 Implement round lifecycle through results_ready, cleaning, and completed with independent execution outcome and round-cleanup status; implement a separate fleet resize/retirement lifecycle and test cancellation/restart without tearing down healthy fleet UEs or erasing failed attempts.

## 4. Real traffic and shared evidence

- [ ] 4.1 Bind identified traffic workers to verified per-UE TUN/IP sessions and distinct flows/receiver ports; measure offered/received throughput, loss, and explicitly labelled RTT.
- [ ] 4.2 Publish one round/generation/policy/sequence snapshot for backend, UI, and AI, preserving source timestamps, native identities, completeness, unknown values, existing freshness, and 60-second connectivity stability.
- [ ] 4.3 Reject stale, partial, superseded, or mismatched evidence and decisions; calibrate and freeze comparison workloads/windows without fabricating improvements.

## 5. Shared UI with truthful lifecycle

- [ ] 5.1 Reuse the original scenario/strategy/topology/AI components through runtime adapters without changing cloud behavior; show remaining 50-UE budget including baseline citizens.
- [ ] 5.2 Connect loading/progress/cancellation/cleanup to actual lifecycle, animate only fresh measured traffic, stop stale flow, respect reduced motion, and display unknown metrics without zero/timestamp fallbacks.
- [ ] 5.3 Keep requested, accepted, installed, and effectVerified action states separate; accurately label no-additional-policy versus physical no-slicing.

## 6. Official actuator and bounded AI

- [ ] 6.1 Implement trusted PCF discovery, exact UE/session binding, official AF routes and authentic fixed-reachability callbacks; honor actual OAuth deployment and prevent replay/arbitrary destinations.
- [x] 6.2 Persist intent/action/binding/fingerprint/reservation before create and returned URI immediately afterward; prove official correlation for lost responses or block retries, new rounds, and cleanup success as unknown.
- [ ] 6.3 Expose only individually proven operations to static/real OpenAI strategies; enforce schema, budget, snapshot revision, and allowlist server-side; disclose model failures and valid no-ops without presenting fallback as AI success.

## 7. Verified round cleanup and fleet retirement

- [ ] 7.1 For round cleanup, stop workers, revoke owned policies, verify native rule removal/restoration, and release scenario bindings while retaining healthy fleet UE/PDU sessions. Only explicit resize/replacement/shutdown normally deregisters UEs and retires exact fleet-owned Pod UIDs after fresh release proof; target zero drains the whole fleet through this guarded path.
- [ ] 7.2 Reconcile persisted resource identities after restart/failure. Residual round resources block completion; residual/uncertain fleet or old-generation resources, including Gen186, are quarantined and block fleet mutation and the next round until separately authorized pinned reconciliation. Report known-scope retirement separately from unsupported global SMF inventory.

## 8. Regression and real end-to-end acceptance

- [ ] 8.1 Contract-test offline 0/1/25/50 and rejection of 51/fractional/negative/non-finite/sum overflow. Live-test at most 25 online UEs and cover A-to-B same-slice reuse, cancellation with round-only cleanup, explicit fleet resize-to-zero retirement, cross-slice re-establishment failure, Gen186/old-generation quarantine, duplicate/restart, stale/mismatched/missing evidence, policy rejection/timeout, invalid AI actions, and cleanup failures.
- [ ] 8.2 Run 32 event selections including baseline-only × three strategies = 96 serial real-network browser-to-native runs, with documented valid allocations, positive selected-group representation, persistent fleet reuse, the live maximum of 25, and real-model AI runs.
- [ ] 8.3 Archive per-run form/API input, shared snapshot identity, all UE/native/receiver evidence, policy effects, and normal round-resource cleanup; separately archive any fleet retirement proof, preserve failed attempts, and rerun fixes without claiming unsupported capabilities passed.
- [ ] 8.4 Validate OpenSpec strictly, run cloud/frontend/backend regressions, independently review evidence, and leave the tested workload clean. Offline fault tests do not replace live native-policy or AI acceptance.
