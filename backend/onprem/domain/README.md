# Domain

領域層驗證城市配置、情境需求、容量與原生證據。組裝城市模型查詢及讀取現場資料的入口分別在 [census](../orchestration/census/city_model.py) 與 [runtime sources](../runtime/sources/)。

| 功能 | 職責與程式入口 |
| --- | --- |
| [city/](city/) | 驗證城市定義、設定版本、空間關係、啟動計畫及應用流量。註冊時依委任的接入規則選擇 gNB。[definitions](city/definitions.py)、[startup](city/startup.py)、[profiles](city/profiles.py)、[startup](city/startup.py)、[applications](city/applications.py) |
| [scenarios/](scenarios/) | 將服務需求轉為流量、SLA 與准入條件，核對回合生命週期及連續性政策。[service_requirements](scenarios/service_requirements.py)、[traffic_contract](scenarios/traffic_contract.py)、[lifecycle](scenarios/lifecycle.py) |
| [intents/](intents/) | 定義動作、配置與授權契約，將提案繫結到服務範圍、觀測修訂及身分。[managed_actions](intents/managed_actions.py)、[allocation_ports](intents/allocation_ports.py)、[proposal_schema](intents/proposal_schema.py)、[scope](intents/scope.py) |
| [capacity/](capacity/) | 以資源請求、校準資料和預算計算容量及准入結果。[path_calibration](capacity/path_calibration.py)、[pod_requests](capacity/pod_requests.py) |
| [evidence/](evidence/) | 驗證註冊、會話、接收端量測、QER 讀回及釋放收據。[registration](evidence/registration.py)、[sessions](evidence/sessions.py)、[observations](evidence/observations.py)、[measurements](evidence/measurements.py)、[teardown](evidence/teardown.py) |

操作員可按快照修訂查詢城市資料。[城市診斷 CLI](../operations/diagnostics/city_model.py) · [生命週期收據](city/LIFECYCLE.md) · [流量單位及生成器上限](scenarios/TRAFFIC_CONTRACT.md)

## City model queries

`CityModelService(ProfileCatalog(records), snapshots=(), clock=...)` exposes
`validate_definition`, `build_bootstrap_plan`, `read_snapshot`, `read_service_bindings`,
`diff_definitions`, `read_capacity` and `query_nf_candidates`.
`read_scenario_lifecycle` reads exact existing scenario-authority event receipts through
an explicitly installed read-only adapter; see [the lifecycle contract](city/LIFECYCLE.md) for its immutable
snapshot mapping, freshness semantics and CLI. The production mapping collector is not commissioned.
There are no write, Helm, network, probe or session-execution ports.
An initial bootstrap plan blocks if state already exists; recovery needs an explicit runtime
reconciliation contract and cannot replay this plan blindly.

```console
python -m backend.onprem.operations.diagnostics.city_model validate --definition city.yaml --profiles profiles.json
python -m backend.onprem.operations.diagnostics.city_model plan --definition city.yaml --profiles profiles.json --snapshot snapshot.json --snapshot-revision revision-1
python -m backend.onprem.operations.diagnostics.city_model read --snapshot snapshot.json --city-id my-city --snapshot-revision revision-1
python -m backend.onprem.operations.diagnostics.city_model capacity --definition city.yaml --profiles profiles.json --snapshot snapshot.json --snapshot-revision revision-1 --policy-ref operator-admission
python -m backend.onprem.operations.diagnostics.city_model candidates --definition city.yaml --profiles profiles.json --snapshot snapshot.json --snapshot-revision revision-1 --query candidate-query.json
```

Exit codes: `0` valid/planned/complete read, `2` invalid/blocked/partial read,
`3` malformed input or inaccessible file. Planning is never proof of execution.
Omitted or unavailable pinned snapshots never fall back to a newer revision.

## Input contract

City fields follow the v0.9 illustrative camel-case structure, now enforced as a closed
`CityDefinition` schema. Unknown fields and retired behavioral settings are rejected.
Every behavioral section is required; this module does not silently fill profile values.
This implementation mapping does not select any new HTTP route or storage engine.

Profile files contain an array of `{ref, version, kind, data}` records. Supported kinds
and their typed payloads are defined in `city/profiles.py`: capacity, nf, services, identity,
core, connectivity, applications, admission, application, startup, application-execution,
traffic. Exact operator-supplied content is hashed and retained
with its version; the configuration revision includes all referenced profile pins.
An identity profile supplies exactly the declared UE roster with stable UE IDs,
credential references and service entitlements. It must not contain inline credentials.
The approved core profile supplies explicit NF/dependency counts and resource requirements.

Resource amounts use integer millicores and bytes. Coordinates use finite metres.
Collection fields are immutable tuples; typed decoding rejects booleans masquerading as counts.
Declared site caps are not reservations. Plan resources sum actual allowlisted workloads,
not every declared site's cap. Host accounting evidence must include allocated, pending,
system reserve, allocatable and an explicit accounting-policy reference.

Snapshots use a pinned revision, city scope, UTC-offset timestamps, explicit evidence
source/references/completeness and per-object observations. Host evidence scope is
`host:<hostId>`. A complete city census represents empty observations as `[]`; missing
census is `null`. Expired or partial empty census does not prove absence.
Per-object evidence must use its exact `nf:<instanceId>`, `gnb:<instanceId>`,
`ue:<ueId>`, `session:<ueId>:<pduSessionId>:<generation>`, `flow:<flowId>` or
`delay:<fromId>:<toId>:<interface>:<kind>` scope. A complete enclosing `city` census
may instead supply city-wide evidence for its included objects; unrelated scopes are rejected.
Session identity is UE ID + PDU session ID + generation, separate from NF incarnation.
SMF is a control reference; only actual UPF instances can occur in the forwarding path.

## Capacity and candidate query contracts

`read_capacity(validated_city, snapshot_revision, policy_ref)` reconstructs the host and
each site's accounting from a complete `ResourceCensus`. Each unique accounting owner has
one **current** state, `pending`, `allocated` or `unknown`, never two historical versions.
Each row also requires a nonempty `subjectRef`, the stable identity of the chargeable
allocation. Both subjects and accounting owners must be unique; changing a category or owner
cannot charge the same resource twice. Actual NF and RAN instances each require accounting
coverage in their matching category; an adjusted host aggregate cannot hide an uncharged gNB.
One operation may legitimately create multiple owners. A reservation becoming an allocation
is represented by the same owner's next pinned snapshot state, not by appending another row.
Duplicates, stale/unknown/expired reservations and aggregate disagreement block calculation;
expired reservations are not silently released. System/RAN/UE/NF/platform/application charges
share this ledger. `systemReserve` is additional unavailable headroom, not a duplicate copy of
allocated system workloads. Usage is not an allocation and is not added to requests.

The census pins `admittedConfigRevision`, `accountingPolicyRef` and `accountingPolicyDigest`.
A configuration reload cannot silently raise running site caps. Missing accounting remains
unknown; static site caps stay visible. Empty sites have zero usage only with a complete fresh
census. Headroom is signed, so an already overcommitted snapshot reports its deficit rather
than clamping it away. A read/proposal does not reserve headroom: two concurrent consumers
still need the executor's atomic revision-checked admission/commit before mutation.

The `admission` profile must explicitly set `resourceBasis: requests` and
`overcommit: forbidden` for this implemented accounting mode. Other supplied policies return
`unsupported-policy`; this is not a default choice of operator policy. `nfRules` explicitly
state `nfType`, `requiredInterfaces`, `requirePfcp`, and `allowNearLimit`. UPF rules cannot
disable PFCP or N3/N4/N6 qualification. Profile values/TTLs are not invented by this module.
The additional query-time policy version/digest is returned as `policyPin`.

`query_nf_candidates(validated_city, snapshot_revision, query)` takes a closed `CandidateQuery`
with `nfType`, `serviceId`, `resources`, `requiredCapabilities`, `policyRef`, `sessionDemand`,
`accessGnbInstanceId`, `smfInstanceId` and `dataNetworkId`. For UPF, the last field is the configured
service DNN; a different destination requires an explicit future mapping contract, not inference.
It returns separately typed site placement proposals and observed serving instances, retaining
eligible/excluded/unknown/blocked verdicts and reasons. There is no implicit ranking or selection.
One site can be in both sets; empty sites need no pre-named instance/slot.

Optional snapshot facts are `nfCapabilities`, `pfcpAssociations`, `connectivity` and
`provisioning`. They pin actual instance incarnations or potential site/type and carry evidence.
Serving checks require current protocol/readiness/health/admission, service/capability,
session headroom, selected-SMF PFCP and directional transport qualifications. They do not
require a not-yet-created session's end-to-end flow probe. Provisioning proposals instead
require site allowances/limits, site+host headroom and explicit image/address/native-identity
prerequisites. Capability/path proofs do not themselves allocate addresses or deploy resources.

Additional exact scopes are `resources:<hostId>`, `resource:<ownerId>`,
`capability:<instanceId>`, `pfcp:<upfId>:<smfId>`,
`link:<fromRef>:<toRef>:<interface>` and `provisioning:<siteId>:<nfType>`.
Transport endpoints use `gnb:<instanceId>`, `nf:<instanceId>`, `site:<siteId>` and `dn:<DNN>`.
The result's `researchStatus` distinguishes one eligible serving UPF from multiple candidates;
availability of multiple candidates is not a claim that optimization occurred.

Native NF identity (within NF type), logical identity, incarnation and definition/placement
references must be consistent. Two logical UPFs aliasing one native identity are not two
eligible candidates. Selected gNB and SMF identities must also be proven. A shared Pod UID
alone does not imply identity aliasing: multiple NFs may share a Pod. For that shape this
implementation requires distinct `container:<podUid>:<containerName>` accounting subject
references, with collector evidence, so shared Pod requests are not charged per NF. Other
shared aggregate shapes return `unsupported-accounting` pending an explicit ownership mapping.
`sharedPodGroups` makes eligible co-located candidates visible; it does not assert independent
Pods or failure domains. These checks do not prove runtime HA or native address uniqueness.

## Scenario startup contracts (read-only)

`validate_scenario_references(validated_city, scenario)` validates an explicit original
participant set, metre positions, per-UE demands, service entitlements and application
catalog membership. It pins application, startup and admission profile versions/digests.
Each demand carries its original QoS, traffic amount and capability tags. Every participant
must have at least one demand. Only a zero-UE city allows an empty participant set.
The `application` profile currently validates the approved adapter identity, digest-pinned
server/client images, explicit tool version, supported services, resources and concurrency.
Reference validation alone does not qualify execution. The application-runtime read below
additionally validates ports and the explicit execution policy; neither operation provisions a server.

`plan_scenario_startup(validated_city, snapshot_revision, scenario)` returns per-demand
reuse/greedy/unknown/blocked receipts. Fresh active, compatible existing sessions are reused
without applying new-session admission, capacity or distance ranking. Thus draining may
retain serviceable existing sessions. A reuse qualification pins the exact session binding
and demand digests, scenario revision, service availability and scoped evidence. Unknown
session census/qualification cannot authorize a duplicate session. A known incompatible
same-service session may expose greedy candidates, but attempts remain blocked until an
explicit transition/recovery contract exists; no release, re-registration or rebuild is implied.

Greedy evaluates only observed gNBs and UPFs. It orders all eligible UPFs under the nearest
gNB before considering the next gNB. gNB ties use its definition `gnbId`; UPF ties use
`instanceId`, with Python Unicode codepoint comparison. Distances use exact rational squares
of the accepted binary64 metre coordinates; square-root metre strings are 40-digit Decimal
display values only. This avoids overflow/underflow and undocumented epsilon grouping.
The `startup` profile explicitly supplies `admissionProfileRef`, `maxAttemptsPerDemand`,
`attemptTimeoutMs` and `smfInstanceId`; none has a product default. A differing serving gNB
requires fresh incarnation-pinned transition capability that explicitly preserves registration
and existing sessions. This is a capability claim, **not** actual switching evidence.

One plan covers every demand of the scenario from a single inventory. Session headroom a
UPF has left is consumed across the demands of that one plan (the first attempt of each
planned demand reserves one slot), so two demands never plan onto the last free slot; a
demand left without any serving candidate is `blocked` and the runtime marks its row
`startup-capacity-exhausted`. The runtime then dispatches serially under the existing host
gate, CAS and journals, takes one shared verification inventory for all outcomes, and plans
again (at most `MAX_STARTUP_REPLANS` = 1 extra round, `domain/city/profiles.py`) only
for demands whose candidate went stale (`candidate-no-longer-qualified`).

Only the **whole-city startup inventory** (`_plan_city_startup` / `_consume_city_startup`) is
constant: opening + one verification [+ one replan round] + the final summary read, independent
of the number of demands. It is not true that the whole startup does a constant amount of
native reading. Per demand the runtime still performs, by design and linearly in the demand
count: (1) the send-time `qualify` capture inside `install_city_admission` (the pdu_admission
revalidation right before the one send), (2) the SMF `read_binding` of the installed admission,
(3) `start_city_workload`: the `capture_workload_path` (`retained_startup`) read, the readiness
probe and the ownership `guard` reads. These are the per-send/per-workload safety reads, not
city inventories. Their elapsed cost depends on the running cluster.

The budget rule has one source: `domain/city/profiles.py` (`MAX_STARTUP_REPLANS`,
`startup_window_ms`, `startup_budget_ms`). `attemptTimeoutMs` is the window of ONE inventory and
of ONE demand's revalidation and send, not of the whole scenario: every demand gets its own
window. `startup_budget_ms(policy, n)` is the bound of those windows,
`(2 + MAX_STARTUP_REPLANS + n * (1 + MAX_STARTUP_REPLANS)) * attemptTimeoutMs`, so it grows by
a bounded number of windows per demand instead of every demand sharing one 120 s window.
`start_city_scenario` takes this value once at entry (the clock includes the opening inventory)
and cuts every demand's send deadline to `min(now + window, budget end)`; once the budget is
spent, `_activate_city_demand` refuses further sends with
`approved-native-timeout-exceeds-remaining-attempt`. The budget leaves every demand its full
window as long as each stage stays inside its own window, so ten UEs are not cut short by it.
The shared verification inventories keep their own window and are not clamped.
A stale-candidate rejection does not count toward `maxAttemptsPerDemand`; a sent activation
always does and is never retried.

The ordered attempts are proposals, not attempt history. Each requires executor-side
revalidation and atomic admission before use, and reconciliation of unknown previous results.
The plan never reserves, retries, registers, creates a PDU, prepares an app or starts traffic;
`executed` and `aiAdjustmentEligible` are always false. Explicit limit truncation is a finite
proposal budget, not proof any attempt occurred or candidate was successfully connected.

`CityModelService(..., scenarios=(scenario, ...))` holds immutable, pinned scenario inputs.
`read_scenario_startup(validated_city, snapshot_revision, scenario_run_id)` reads that exact
scenario and the snapshot's `startupCensuses`; it cannot infer/shrink population from observed
UEs. No stored scenario or requested snapshot returns a revision error, never latest fallback.
Per-demand success requires fresh registration, active matching PDU/current NF and gNB
incarnations, plus UE-path verification. UE aggregation is mutually exclusive: unknown,
then pending, then failed, otherwise all-demand success. Unfinished work therefore does not
become a terminal all-UE failure. All original demands, requested positions and evidence
timestamps remain visible; unmet demand is not removed from the denominator.

The facade computes the same pinned `read_application_runtime` qualification used by
application reads and passes that result to startup summary. Only its per-run
`workloadActiveProven` verdict, joined to the exact scenario/demand and startup session,
can open the AI entry gate. Thin `StartupCensus.workloads` fields are retained for diagnostic
input compatibility only; their active/bytes/path booleans cannot override missing app,
server, backend, UE-user-plane, ownership or epoch proof. Probe, signalling, estimated
bytes, registration and PDU presence do not qualify. Traffic-active
UE count is independent of the four population categories; one successful demand can
produce traffic while another remains unmet. Partial startup preserves all unmet inputs.
Demands with an established path but no qualified formal workload remain in unmet demand;
they cannot make the overall startup complete. All confirmed UE failures without workload
wait for user action; zero UE reports `no-ues`.
This is an entry-gate read, not a running-scenario AI stop rule or lifecycle authority.

Additional exact evidence scopes are `reuse:<scenarioRunId>:<demandId>`,
`access:<ueId>:<gnbInstanceId>`, `transition:<ueId>:<fromGnbInstanceId>:<toGnbInstanceId>`,
`startup:<scenarioRunId>`, `startup:<scenarioRunId>:<demandId>` and
`workload:<scenarioRunId>:<trafficRunId>`. As with other facts, a complete city-scoped proof
may cover its included objects. Startup census also pins the complete validated scenario digest.

CLI operations are `validate-scenario`, `plan-startup` and `read-startup`. They require
`--definition city.yaml --profiles profiles.yaml --scenario scenario.yaml`; the latter two
also require `--snapshot snapshot.json --snapshot-revision <exact-revision>`. CLI codes
remain 0 for a valid/planned/read result, 2 for invalid/blocked/unknown, 3 for malformed
input. A partial result may return 0 but retains explicit failed/unknown demands and does
not claim full acceptance.

## Application runtime contracts (read-only)

`read_application_runtime(validated_city, snapshot_revision, scenario_run_id=...)` or
`endpoint_id=...` requires exactly one nonempty scope and reads `applicationCensus` from
the exact city/config/snapshot. Unknown collections remain null; only complete fresh
census without conflicts can prove scoped absence. Full-census validation precedes scope
filtering, so foreign consumers and orphan allocations cannot be hidden by querying another
scenario or endpoint. Raw observations and per-object qualification issues remain visible.

The `application` profile adds explicit `ports` (named protocol/port/purpose/direction
sets), `placement: central-only` and `executionPolicyRef`. Missing fields stay null for
backward-compatible declaration reads, but application-runtime qualification is blocked.
An `application-execution` record supplies bounded probe/startup attempts and timeouts,
UE-user-plane/return-path requirements, drain and retention policy. All values are explicit.
The approved normal-end contract stops scenario-owned traffic, waits at most **30,000 ms**,
retains resources and waits for user on missing stop proof/timeout, requires saved results
and empty fresh consumer census before cleanup, and retains results without automatic
expiry in the operator's existing persistent-workspace reference. This approval does not
choose probe ports/retries or implement stop, preservation, cleanup or a storage adapter.
The query returns `cleanupEvaluated: false` and never authorizes deletion.

`ApplicationInstance` carries its profile pin, **observed** server image/tool version,
native incarnation/Pod references, managed/referenced mode, owner scenario, consumers,
central site/host, resources, readiness/health/admission and flow headroom. A declared image
pin is not substituted for an unobserved runtime image. Application allocation joins the
existing shared host/site resource ledger via exact accounting owner/instance/resource
amount; there is no second app pool. App and NF may share a Pod only with distinct explicit
container accounting subjects. A separate owner/category cannot double-charge a Pod.
Parallel flows, not only consumer/UE count, are checked against explicit concurrency.

`ApplicationEndpoint` separates logical endpoint ID/revision, IP/FQDN entry, optional
Kubernetes Service reference, resolved addresses with their own evidence, and actual backend
identities/addresses/ports/incarnations. Resolution never substitutes entry IP for backend
or proves a UE path. Unknown backend remains unknown. Endpoint and backend ports must be
explicitly covered by the profile; implicit Service target-port translation is not inferred.

`ApplicationTrafficRun` references the existing UE-scoped SessionKey and FlowBinding, with
scenario/demand, exact slice/DNN, application/endpoint revisions, selected named port,
connection epoch, traffic profile pin, observed client image/tool and backend. A `traffic`
profile explicitly defines adapter, workload/probe purpose, protocol/direction, offered bps,
parallel flows, measurement window and repetition; a window is not a scenario end trigger.
Proof of active workload requires matching current registration/session/flow, an exact
session-binding digest, UE data-interface and return-path proof, and separately scoped
positive-byte UE **and** server measurements at the same endpoint/backend/connection epoch.
Probe/estimated/signalling evidence cannot qualify formal workload. Multiple runs may share
one UE/PDU and one same-scenario application; no per-UE server assumption is introduced.
`workloadActiveProven` is a read verdict, not execution of AI or a continuity/HA claim.
The startup facade consumes this verdict. Unknown or inconsistent existing session service/catalog/slice
identity cannot prove a demand has no existing PDU and cannot authorize greedy creation.

Exact scopes: `applications:<cityId>`, `application:<instanceId>`,
`consumer:<instanceId>:<runId>`, `endpoint:<endpointId>`, `resolution:<endpointId>`,
`backend:<endpointId>:<backendId>`, `traffic:<runId>`, `application-path:<runId>` and
`measurement:<runId>:<ue|server>`. All pin the same snapshot revision and UTC-offset freshness.
Resolution uses its exact scope; other facts may use a complete city-scoped collector proof.

CLI: `read-application --definition city.yaml --profiles profiles.yaml --snapshot snapshot.json
--snapshot-revision <revision> --scenario-run-id <run>` (or `--endpoint-id <id>`). Supply
`--scenario scenario.yaml` to verify run demands; absent scenario evidence does not become
successful workload. Exit 0 requires a known result; partial/unknown/error exits 2.
