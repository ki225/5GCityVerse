## 1. Review and native capability safety

- [ ] 1.1 Obtain written design review approval before implementation or live policy operations; record pinned compiled-image/source correspondence and unsupported operations.
- [ ] 1.2 Validate official gtp5g v0.10.1 kernel/go-upf/netlink ABI, read-only observation, and rollback compatibility; do not treat its lock fix as SMF UpdateQER support.
- [ ] 1.3 Inventory every module consumer and network namespace; require dedicated isolation or authority over all affected workloads before module-global QoS maintenance. Capture and restore/read back previous settings unless persistent rollout is separately approved.

## 2. One-UE official policy capability gate

- [ ] 2.1 Prove official N5 application-session create, PCF-to-SMF notification, PFCP processing, and native PDR/QER/QFI installation for one correctly bound UE.
- [ ] 2.2 Prove independent UL/DL receiver effects with RAN AMBR above the tested cap, N3/N6 evidence, an unchanged-UE control, and predeclared tolerances/windows.
- [ ] 2.3 Prove official deletion, rule removal, baseline restoration, normal UE release, failure rollback, and uncertain-create reconciliation; block unsupported operations without TC, custom endpoints, direct DB writes, synthetic callbacks, or automatic PDU reconnect fallback.

## 3. Durable rounds and the shared UE budget

- [ ] 3.1 Implement disjoint baseline/event SUPI ownership with integer total 0–50; enforce the same ceiling in UI, every on-prem mutation route, compatibility routes, and AI admission.
- [ ] 3.2 Reserve capacity through verified release, serialize rounds, persist identities and action journals, and implement idempotent submissions and conflicting-start rejection.
- [ ] 3.3 Implement lifecycle through results_ready, cleaning, and completed, with independent execution outcome and cleanup status; test cancellation/restart without erasing failed attempts.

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
- [ ] 6.2 Persist intent/action/binding/fingerprint/reservation before create and returned URI immediately afterward; prove official correlation for lost responses or block retries, new rounds, and cleanup success as unknown.
- [ ] 6.3 Expose only individually proven operations to static/real OpenAI strategies; enforce schema, budget, snapshot revision, and allowlist server-side; disclose model failures and valid no-ops without presenting fallback as AI success.

## 7. Verified owned-scope cleanup

- [ ] 7.1 Stop workers, revoke owned policies, verify native rule removal/restoration, normally deregister UEs, and retire exact owned Pod UIDs after fresh release proof.
- [ ] 7.2 Reconcile persisted resource identities after restart/failure; residual or uncertain resources block the next round and completed state. Report known-scope release separately from unsupported global SMF inventory.

## 8. Regression and real end-to-end acceptance

- [ ] 8.1 Test 0/1/50, reject 51/fractional/negative/non-finite/sum overflow, and cover duplicate/cancel/restart, stale/mismatched/missing evidence, policy rejection/timeout, invalid AI actions, and cleanup failures.
- [ ] 8.2 Run 32 event selections including baseline-only × three strategies = 96 serial real-network browser-to-native runs, with documented valid allocations, positive selected-group representation, and real-model AI runs.
- [ ] 8.3 Archive per-run form/API input, shared snapshot identity, all UE/native/receiver evidence, policy effects, and normal cleanup; preserve failed attempts and rerun fixes without claiming unsupported capabilities passed.
- [ ] 8.4 Validate OpenSpec strictly, run cloud/frontend/backend regressions, independently review evidence, and leave the tested workload clean. Offline fault tests do not replace live native-policy or AI acceptance.
