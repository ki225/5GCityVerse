# On-prem UE runtime implementation status

註冊、PDU 和使用者流量各自有原生讀回條件。城市啟動由委任名冊決定居民及其服務範圍。

## Implemented

- `GET /api/system/health` includes UE state. Use `POST /api/city/start-bootstrap` for commissioned resident registration.
- Durable SQLite generations, idempotent equal targets, unique allocation,
  process fencing, restart observation invalidation, websocket `ue_status`.
- Explicit-context Kubernetes launch driver with NGAP/subscriber gates, fixed
  ownership labels, batch ramp, previous generation teardown and timeout cleanup.
- Native AMF and SMF OAM reads, identity/context joining and strict versioned
  independent evidence validation. No count is inferred from Pod replicas.
- In-process `NativeCollector` joins native OAM, fresh UPF kernel-exporter
  snapshots, Kubernetes ownership/UIDs, bulk subscriber reads and actual probes.
- `TunProber` discovers nodes/interfaces and independently reads every SUPI's
  `nr-cli --exec ps-list` (session ID, IP, DNN and S-NSSAI), then batches `ping -I`
  inside that Pod: two kubectl exec calls per Pod, up to eight Pods and 64 ping
  processes per Pod concurrently. Tests cover 1000 fixture UEs in 20 Pods with
  40 exec calls, not 3000. Target-cluster throughput remains unverified.
- Explicit subscriber CLI, four-slice profile, read-back and uniqueness checks,
  idempotent creation and fail-closed drift detection without resetting live SQN.

- `runtime/ue/`: `reattach_ue_via_gnb(*, supi, target_gnb_id, owner_id,
  operation_id, expected_serving_gnb_id, timeout_seconds)` moves one resident UE to
  another deployed gNB by deleting its UE Pod (SIGTERM -> NAS deregistration), creating
  the same resident manifest with `GNB_HOST` = target gNB workload, waiting for
  registration through that gNB, activating the PDU session and checking the UE IP.
  The standalone move attempts to restore the original gNB on failure. Returns
  `{supi, serving_gnb_id, state: attached|pending|failed, evidence_ref, ...}`; raises
  `ReattachRefused` on owner conflict or serving-gNB mismatch. Ports are installed with
  `install_reattach_ports(KubeadmReattachPorts(driver, evidence_reader, commission))`;
  writes go through the driver's fenced `_prepare_mutation`/`_dispatch_prepared`.
  During a managed demand, the scenario coordinator supplies `handoff` and
  `guard`. The native port checks the durable traffic-stopped stage before
  each write. It retains the charged claim and Pod name, observes the new Pod
  UID and confirms the old session's release across all commissioned SMFs.
  For a targeted UPF move it calls `before_activate` at that point. It then
  verifies the new SMF context, serving gNB, UE IP and original DNN/S-NSSAI.
  An ambiguous write resumes through readback of the same operation. SQLite
  and recorded native transports exercise this path in tests. Target-cluster
  UE movement and resulting traffic quality require a live run.
- `RegistrationEvidenceConfig.additional_gnbs` lets the registration evidence reader
  read several gNB sources; a UE's `serving_gnb_id` is the one gNB source that lists it.

## Native collection and deployment requirements

`CITYVERSE_ONPREM_EVIDENCE_MODE=native` selects the implemented in-process
coordinator. It shares the controller's durable GenerationStore directly; no
browser evidence upload or second generation service is involved. Four UPF
sidecars expose `/v1/upf-state` from fresh gtp5g netlink PDR/FAR dumps. Native OAM
supplies SUPI/session identity; the coordinator joins unique PDU IPs to actual
kernel sessions, retains unresolved kernel records as residual contexts, and
uses Pod UID/generation ownership for UE attribution. UPF namespace/exporter
epoch changes reset the stability window.

The collector makes four bulk MongoDB reads of UDR authentication, AM, SM and
SMF-selection subscriptions, comparing all 1000 SUPIs, four allowed slices,
DNN and the mounted credential groups. It never returns raw subscriber records
or key/OPc values. gNB `nr-cli --exec status` must report `is-ngap-up: true`.
Collection has a 12-second deadline; evidence remains limited to 15 seconds of
age. Missing or incompatible sources fail closed with a fixed source phase and
exception class, never raw credential-bearing error text.

Without an intent, native mode observes generation 0 read-only; no UE workload
mutation occurs. Pinned SMF has no upstream full context-inventory endpoint, so an empty
AMF and empty kernel dump cannot prove absence of unknown SMF orphan contexts.
The adapter makes a real SMF capability request even with no AMF contexts,
persists known SMF references beside the UE SQLite store across restarts, and
queries them until an explicit native 404. An earlier opt-in pinned inventory-v1
diagnostic prototype used `sync.Map.Range`, but its traversal
is not an atomic snapshot. It can add newly discovered release
obligations, never delete old obligations, and still reports
`inventoryComplete: false`: zero remains `verification_unavailable`, never
`stopped`. Positive UE intents can be commissioned through the API once source
capabilities, subscriber pool and NGAP are healthy, but the full zero-baseline
acceptance runner intentionally cannot pass this inventory-consistency limitation.
That prototype is not used by default and has not been deployed. No context reset
is performed.

The source code and fixture tests do not demonstrate that the target deployment
has kernel modules, compatible images, access to native APIs, or sufficient
capacity. Deploy the sidecars and commission all sources before live UE gates.

啟動命令、原生環境檢查與狀態檔見[啟停指南](../../../docs/onprem-launchers.md)。

Native SMF OAM exposes SUPI, session ID, S-NSSAI, DNN, PDU address and connection
state, but its `Tunnel` field is not populated. Merely mapping a slice to its
configured UPF does not prove a tunnel. Existing patched-SMF logs are not a
valid substitute for the locked unmodified upstream runtime. No fallback
collector, generated traffic or success-log multiplier is provided.

The native adapter was checked against the actual free5GC v4.2.2 submodules:

- AMF `02675d949f207a95379af458c7e80fabe802d728`,
  `internal/sbi/processor/oam.go` and `internal/sbi/api_oam.go`.
- SMF `2232d2992f204207e58830ac8ee55bf0cd832f92`, same files.

WebConsole provisioning uses the pinned `/api/subscriber/{supi}/20893` GET and
`/api/subscriber/{supi}/20893/1` POST contract. Existing profile drift is rejected;
PUT/PATCH is not used because it could reset the live AKA sequence number.
The CLI verifies the web profile; native collection independently compares the
actual UDR authentication data before allowing UE launch.
An unsupported schema stops provisioning, rather than reporting success.

## Configuration

| Environment variable | Default / purpose |
| --- | --- |
| `CITYVERSE_ONPREM_RUNTIME` | `legacy`; set `kubeadm` only as the explicit migration selector after gates |
| `CITYVERSE_ONPREM_UE_STATE_FILE` | `.tmp/onprem-ue.sqlite3`; persistent volume required in deployment |
| `CITYVERSE_ONPREM_EVIDENCE_MODE` | absent: external HTTP adapter; `native` enables in-process native collection |
| `CITYVERSE_ONPREM_UPF_EVIDENCE_URLS` | JSON map of exactly four slice names to sidecar base URLs; defaults to namespace service DNS |
| `CITYVERSE_ONPREM_MONGO_URI` | required in native mode; read-only Mongo credentials from local secret environment |
| `CITYVERSE_ONPREM_MONGO_DATABASE` | `free5gc`; deployed UDR database name |
| `CITYVERSE_ONPREM_CREDENTIALS_FILE` | required in native mode; mounted `groups.json`, never put key values in environment |
| `CITYVERSE_ONPREM_EVIDENCE_URL` | absent: `verification_unavailable`; trusted internal collector base URL |
| `CITYVERSE_ONPREM_EVIDENCE_TOKEN` | optional bearer token, load from Secret |
| `CITYVERSE_ONPREM_AMF_OAM_URL` | explicit AMF SBI base URL enables native OAM joining |
| `CITYVERSE_ONPREM_SMF_OAM_URL` | explicit SMF SBI base URL, required with AMF URL |
| `CITYVERSE_ONPREM_OAM_TOKEN` | optional NF OAuth bearer token, load from Secret |
| `CITYVERSE_ONPREM_UE_MUTATIONS_ENABLED` | `false`; `true` explicitly enables Kubernetes mutations |
| `CITYVERSE_ONPREM_KUBE_CONTEXT` | required for mutations; never defaults to current context |
| `CITYVERSE_ONPREM_NAMESPACE` | `free5gc-onprem`; must carry `cityverse.io/platform=kubeadm` |
| `CITYVERSE_ONPREM_UE_BATCH_SIZE` | `50`; integer 1–250 |
| `CITYVERSE_ONPREM_UE_BATCH_INTERVAL` | `30` seconds default, minimum `2` |
| `CITYVERSE_ONPREM_UE_TEMPO_MS` | `500` default; real `nr-ue -t` per-UE startup delay, integer `1..60000` |
| `CITYVERSE_ONPREM_UE_TIMEOUT` | `900` seconds; cleanup current owned UE Pods on timeout |
| `CITYVERSE_ONPREM_UERANSIM_IMAGE` | official v4.0.1 image pinned to platform-verified digest |
| `CITYVERSE_ONPREM_UE_INIT_IMAGE` | `python:3.12-slim`; pin an approved digest before live rollout |
| `CITYVERSE_ONPREM_WEBCONSOLE_URL` | explicit installation provisioning URL |
| `CITYVERSE_ONPREM_WEBCONSOLE_TOKEN` | provisioning token from Secret |

Do not set the mutation flag until platform preflight, inventory review,
subscriber pool and native evidence sources are ready. The namespace
label is an operator attestation, not an independent proof of platform identity.
The driver does not create the namespace or add that label.

The existing migration selector remains `legacy` until live gates pass. In
`kubeadm` mode health, slices, metrics and free5gc status read the new evidence;
old scenario trigger requests return 409. The supported native target is the Ubuntu kubeadm cluster.

For a host process, use a dedicated `KUBECONFIG`, explicit context, and loopback
port-forwards for AMF/SMF SBI, MongoDB, and all four UPF evidence services. In
that case override `CITYVERSE_ONPREM_UPF_EVIDENCE_URLS` with the four localhost
base URLs; host DNS does not resolve Kubernetes `.svc` names. Keep the generated
environment file and credential file under ignored `.cache/kubeadm-lab`, never
commit them. Start one process from the project root:

```text
python -m pip install -r backend/onprem/operations/deployment/requirements.txt
python -m uvicorn backend.onprem.api.system.server:app --host 127.0.0.1 --port 8000 --workers 1
```

Useful commissioning checks are `GET /api/system/health` and
`GET /api/city/bootstrap-status`. For example, `phase=native_upf_embb` isolates the eMBB
kernel source; `phase=subscriber_pool` isolates Mongo profile verification.
An unavailable phase must be repaired before claiming registration or traffic.

## Identity and credentials

Pool: `imsi-208930100000001` through `imsi-208930100001000` inclusive.
Four immutable groups of 250 SUPIs share one key/OPc per group. Credentials
follow the SUPI group even when slice assignments change. A range crossing a
group boundary splits into multiple launch units; groups are not synonymous
with launch Pods. The default launch unit is at most 50 UEs to enforce the
50-UE ramp without restarting a growing 250-UE multi-process instance.

Secret `cityverse-ue-credentials` contains `groups.json`: an array of exactly
four objects with 32-hex-digit `key` and `opc`. The init container reads it and
writes the UE config to a memory-backed volume. No secret value is included in
Pod environment variables, ConfigMaps or public status. UE Pods require
privileged access to create TUN devices and run only on RAN-labeled nodes.

Provision explicitly from the project root after mounting the credentials:

```text
python -m backend.onprem.operations.provisioning.subscribers --credentials-file /credentials/groups.json   --identity-mapping /secure/commission/identity-mapping.json --apply
```

## Collector contract: cityverse.evidence/v1

The native in-process adapter returns the following internal structure. The
optional external HTTP adapter expects the same structure at internal-only
`GET /v1/generations/{generation}/evidence`; no such public endpoint is added:

```text
schemaVersion: cityverse.evidence/v1
generation: integer
observedAt: timezone-aware ISO 8601
sources: {ue,amf,smf,upf,traffic: {available:true,source:string,observedAt,epoch?}}
subscriberPool: {verifiedCount:1000,credentialsMatched:true}
gnb: {embb,urllc,mmtc,v2x: {ngapAssociated:true,observedAt}}
ues: [{supi,generation,
  amf:{registered,observedAt},
  smf:{sessionId,sessionCount:1,established,sst,sd,dnn,ip,upf,observedAt},
  upf:{sessionId,upf,ip,pfcpSeid,uplinkTeid,downlinkTeid,observedAt},
  ue:{sessionId,running,podUid,tun,ip,observedAt},
  traffic:{sessionId,success,podUid,interface,sourceIp,endpoint,
           transmitted,received,observedAt}}]
```

`sessionId` is a decimal string 1–255; `pfcpSeid` a positive decimal uint64
string; TEIDs are positive uint32 JSON integers; bools are not integers here.
All rows must include actual generation attribution, not relabel old contexts.
Return all runtime-owned contexts, including residual generations and unallocated
SUPIs. Empty rows may be reported only after querying all required sources.
Duplicate identities, IPs, `(podUid,TUN)` mappings, wrong generation or stale
observations cannot produce `established`. Native OAM replaces AMF/SMF fields;
the independent UPF record supplies observed UPF mapping.

The trusted N6 endpoints are fixed to `172.22.61.20` (eMBB), `.62.20` (URLLC),
`.63.20` (mMTC), `.64.20` (V2X). A collector-supplied endpoint map cannot override
those targets. Every observation must be no older than 15 seconds and not predate
the generation; a gap over 15 seconds resets the 60-second stable window.
Public `perUe` includes only whitelisted identity/probe fields, never raw secrets.

## Deregistration evidence

Timeout handling requests normal UE deregistration rather than deleting Pods
immediately. A command ACK does not prove shutdown: UERANSIM may cancel a
deregistration command while authenticating and subsequently register. Pod
removal therefore requires actual per-SUPI `MM-NULL` state (or exact
`MM-DEREGISTERED/NO-SUPI` with both SIM absent and emergency false), fresh post-ACK
AMF/SMF/UPF release observations, and atomic UID-constrained deletion. Missing
evidence or residual sessions retains the Pod; it is not a successful cleanup.
Only currently registered/normal-service UEs receive normal deregistration;
in-flight deregistration is not reissued. Retries are bounded to three per
SUPI/Pod UID in a controller process, at least 30 seconds apart. Termination
uses the separate native release observation path without requiring disabled
UEs to continue passing traffic probes; that path cannot establish a positive
traffic-verification result.

## Readiness after NF maintenance

Pod `Ready` is not proof of NRF registration. The lab's NRF rollout left the
still-running PCF, SMF and NSSF undiscoverable (`nfInstances: null`), while AMF
repeatedly logged `AMF can not select an PCF by NRF` and registered no new UEs.
Before UE launch after NRF maintenance, query native NRF discovery for AMF,
AUSF, UDM, UDR, PCF, SMF and NSSF; each required NF must be discoverable with
`nfStatus: REGISTERED` and the expected service. Do not repair this by fabricating
NF profiles or relaxing UE evidence gates. Coordinate supported NF registration
recovery; any NF restart requires a known-session cleanup and impact review.

Similarly, UERANSIM's `is-ngap-up: true` alone can remain stale after an AMF
restart. Reconfirm the current SCTP association and a fresh NG Setup exchange;
do not treat a historical log or cached CLI boolean as a fresh connection.

## Managed placement and measurement

The managed planner can propose `deploy_gnb` at a catalog gNB facility. Commissioning supplies the transport and workload identity.
A same-plan `reattach_ue` targeting that facility waits for deployment readiness. The native deployment port reads back
the operation-owned objects and the ready Pod, then reconciles the observed topology. A city with every catalog gNB
already deployed has no candidate for this action.

An `add_upf` placement binds the facility to an operator-supplied template and node. Native evidence must identify
the placed Pod, its N3 address and its active session keys before those sessions can be attributed to that site.
Managed placement reads the native controller document and target sites from `pendingSources.upf-journal`.
The city host must have its UPF SQLite journal enrolled, the configured SMF origin must match the session
inventory, and the template must identify the selected facility and node. Deployment creates the pinned
ConfigMaps and Pod synchronously under the host gate, then confirms SMF registration and selection.
Managed deployment uses the host-enrolled UPF journal and the commissioned controller template on the scenario
host. The controller read endpoint must independently observe the same Pod UID and placement after deployment.
The supplied SMF supports selecting a UPF for new sessions. A commissioned `assign_sessions` grant with
`mode=reestablish` reserves a UPF between release and activation of the replacement PDU. For observe-only
continuity scenarios, `managed_workload_interruption_seconds` sets the operator's interruption budget for new
managed intents. The city-20ue example sets 30 seconds. Exact old job stop, native UE and UPF readback,
the original receiver UID, and a fresh job report precede publication of a replacement session binding.
The operation journal retains the original session and job for comparison across rounds.

Round progress uses the decision's own bound probe samples to compare RTT and loss alongside receiver throughput.
## Segmented UE-to-UPF latency (`runtime/ue/latency_model.py`, `latency_rules.py`, `latency_reconcile.py`)

Equivalent model, not a physical value. Switched on by the runtime-profile field
`latencyModel {enabled, aMsPerMetre?, bMsPerMetre?, tierMs?{edge,distributed,central},
jitterRatio?, accessLossPerKm?}`, compiled to `city.transportDelay.latencyModel`;
omitted numbers keep `DEFAULT_LATENCY_MODEL` (the single source of the values).

- `rtt_ms = 2 * (access_m * a + backhaul_m * b + tier_ms[UPF tier])`, defaults
  a=0.004, b=0.001 ms/m, tiers edge 1 / distributed 3 / central 6 ms, jitter +-5 %
  per segment, access loss 0.1 %/km per direction. Validation enforces a > b,
  edge <= distributed <= central, finite nonnegative values.
- access_m: UE scenario position (live scenario definition, never
  `bootstrapPosition`) to the serving gNB (Pod `spatial-access` annotation);
  backhaul_m: gNB to the site of the session's UPF. The default route uses the compiled
  `n3Links`. An `add_upf` grant with a fixed `facility_id` pins a template labelled
  `cityverse.io/compute-site-id` to a site in the city catalog. Reconciliation joins the
  native controller's SMF/kernel session keys to the pod UID, observed Multus N3 address,
  site and node. UEs on the same gNB can use distinct backhaul and tier rules.
- Managed rounds pin the established session key for each demand, including its epoch.
  The bundled SMF selects a UPF for a new session through a pretraffic admission.
  The pretraffic planner reserves its SUPI, PDU session ID and nonce, installs the
  admission for a verified native UPF UUID, and reads the binding after establishment.
  With a commissioned interruption budget and a `mode=reestablish` grant, the managed runner
  verifies that the old slot is empty, installs the one-use admission, and checks the
  replacement's epoch, service, UPF identity and native traffic evidence.
  In-place `mode=migrate` requires separate native migration capability.
- Rules (tc netem, one per segment, inside each Pod's network namespace):
  UE `ueTun0` root (access uplink); gNB `eth0` HTB class per UE Pod IP + UDP
  (access downlink); gNB `n3` class per UPF N3 IP (backhaul uplink); UPF `n3` class
  per gNB N3 IP (backhaul + tier downlink); UPF `n6` root (tier uplink).
- Applied by `NETWORK_LATENCY` mutations (kubectl exec, no allocation state) after
  every PDU session activation, including reattach: the activated UE Pod plus every
  gNB and UPF Pod are reconciled. Each Pod has its own lock. Activation reuses a
  successful readback for the same Pod UID and plan. A new UID triggers a read.
  After a topology change, call `reconcile_topology(driver, commission, topology_source)`
  once the new Pod is Ready. This bypasses the cache. There is no periodic replay.
  With `latencyModel` absent or disabled, activation only clears previously recorded rules.
  Root handles `cafd:` and `cafe:` identify owned rules. Foreign roots appear as
  `foreign-qdisc` in the Pod result. Explicit `enabled: false` may remain in the ConfigMap.
- `GET /api/network/topology` exposes `latency` with the modeled RTT, path segments, desired and observed Pod rules, and application status.
