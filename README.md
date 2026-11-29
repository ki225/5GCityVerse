# 5GCityVerse

5GCityVerse is a 5G network experimentation platform that combines smart city scenarios, an AI orchestrator, and free5GC. City scenarios allocate existing simulated residents and start their traffic so operators can observe network behavior under different service requirements and experiment with AI driven resource changes.

![](./src/img/image.png)

## Main features

- **City scenarios and visualization:** Present eMBB, URLLC, mMTC, and V2X demand through city events, with UE, traffic, and execution status.
- **AI decision and execution:** Domain agents assess the same frozen city demand and network observations. A separate authorization step controls supported native actions and records their execution and observed effect.
- **free5GC integration:** free-ran-ue simulates access and UEs. AMF, SMF, and UPF establish the data path, while the project's SMF QER API adjusts QoS for existing sessions.
- **Observability and records:** Combine Kubernetes, native QER, and receiver traffic evidence with checkpoints and verified lessons.

## Architecture

1. In **全城需求**, select existing UEs and their service, traffic, quality, and continuity requirements from the commissioned city catalog. Save and freeze the demand revision.
2. Start the frozen scenario. Follow UE registration, serving gNB, PDU sessions, traffic jobs, and fresh receiver evidence in the workspace. The map shows the residents' assigned city positions.
3. Once the managed scenario has fresh receiver evidence, explicitly request an AI decision for that round. The workspace presents the decision, authorization, execution, and observed fulfilment. Use the separate scenario stop control to end traffic and track release.

Follow the [on-prem deployment](#on-prem-deployment) below for the four-gNB city. The [walkthrough](docs/onprem-walkthrough.md) also records earlier single-session experiments.

![5GCityVerse layered architecture](src/img/architecture-16x9.png)

## Backend modules

| Directory | Responsibility |
| --- | --- |
| [core/](backend/onprem/core/README.md) | Shared errors, contracts, settings, time and JSON codecs, dispatch and journal identifiers. |
| [domain/](backend/onprem/domain/README.md) | City, scenario, intent, capacity and evidence models and rules. |
| [storage/](backend/onprem/storage/README.md) | SQLite connections, transactions, journals and repositories. |
| [runtime/](backend/onprem/runtime/README.md) | Native clients, resource and UE control, traffic, policy, observation sources and teardown. |
| [intents/](backend/onprem/intents/README.md) | Intent application workflows, planning, observability and operator interfaces. |
| [agents/](backend/onprem/agents/README.md) | Domain roles, model access and bounded discussions. |
| [orchestration/](backend/onprem/orchestration/README.md) | Application composition, commissioning, census, bootstrap and scenario workflows. |
| [api/](backend/onprem/api/README.md) | HTTP and WebSocket endpoints, public queries and projections. |
| [operations/](backend/onprem/operations/README.md) | Deployment, provisioning, diagnostics, calibration, collection and recovery. |

Build inputs live in [images](backend/onprem/images/README.md) and [traffic_manager](backend/onprem/traffic_manager/README.md). See the [backend overview and dependency diagram](backend/onprem/README.md).

The main application registers its HTTP and WebSocket endpoints in [api/app.py](backend/onprem/api/app.py). Read requests use query parameters and commands use POST with a JSON body. The [API reference](backend/onprem/api/README.md) lists the parameters, error responses and separate native listeners.

## On-prem deployment

The reference city has **20 residents, four gNBs and seven logical sites**
(one Central, two Distributed and four Edge). Residents are assigned round-robin:
UEs 001–004 use gNBs 1–4 respectively, and that pattern repeats through UE 020,
giving each gNB five residents. Central hosts AMF, AUSF, UDM,
UDR, NRF, SMF, PCF and NSSF, plus one initial shared UPF. MongoDB and WebUI
are platform dependencies. Distributed and Edge sites start without UPFs.
The reference operator policy authorizes `update_qos` on eligible sessions.
Creating, moving or removing a UPF requires additional verified capabilities
and operator policy.

Host checks on 2026-11-24 used Ubuntu 24.04.3 under WSL2 and a single
Kubernetes v1.34.12 node. The deployable render, fresh commissioning, Bound
MongoDB volume, 20-row roster and native environment check passed. The backend
created all 15 initial workloads and 20 resident Pods. WebConsole returned all
20 subscriptions. AMF reported 20 registered UEs, and each of the four gNBs
reported five members. Chrome loaded the live catalog and verified all 11
selectable map objects against the configured coordinates.

On a second run with empty project state and cached images, the localhost
UI opened after 2 min 2 s. All 15 infrastructure workloads were Ready after
37 min 49 s. The UI confirmed 20 registered UEs after 3 h 11 min 20 s,
including two interruptions while checking Kubernetes node versions and a
same-state restart. Bootstrap creates the core and gNB workloads first, then
starts residents in order and checks their native registrations.

During the host run, UE 001 sent UDP traffic through gNB 1 and the shared UPF.
The receiver measured 1.201 Mbit/s over five seconds. After the operator set
the uplink QER to 350 kbit/s for that session, the receiver measured 0.350
Mbit/s. These readings verify the traffic path and the operator calibration
step described below. AI execution has its own decision and readback records.
Ending the first scenario removed its sender and receiver application while
retaining all 20 registrations and its PDU session. A second scenario used
UE 002 on gNB 2 and a new receiver. That receiver measured 750,000 bytes in
4.999 seconds, with all 625 UDP packets received.
After ending the second scenario and following the shutdown steps, the
project namespace, its volume, the five project network links and its CRI
sandboxes were gone. The UI and API ports were closed.

The host setup provides prerequisites. Helm packages the manifest. The native
backend creates the commissioned workloads and records their Kubernetes UIDs.
Keep the same private state directory when resuming a deployment. Running a
separate full-chart Helm installation creates conflicting workload ownership.

### Prerequisites

On Ubuntu 24.04 with an existing Kubernetes cluster, install:

- Bash and Git
- Python 3.11+ with `pip` and `venv`
- Node.js 22.12+ with npm
- Docker with BuildKit for building the reference SMF, or its approved Linux/amd64 image archive
- `kubectl`, Helm 3, `crictl` and access to the local kubelet and CRI runtime
- Multus with the NetworkAttachmentDefinition CRD and the `ipvlan` and
  `static` CNI plugins on the selected node
- Compatible gtp5g and SCTP kernel support and the `cityverse.io/gtp5g-ready=true`
  node label used by the UPF workload

See the [infrastructure guide](infrastructure/onprem/README.md) for host preparation and the [startup guide](docs/onprem-launchers.md) for the backend environment.

### Install dependencies

Run once from the repository root. The backend, `render.sh` and the launcher all
need an environment that has `backend/onprem/operations/deployment/requirements.txt` installed; without
it the launcher only reports `Readiness timed out`.

```bash
python3 -m venv ~/.venvs/5gcityverse-onprem
source ~/.venvs/5gcityverse-onprem/bin/activate   # or: export ONPREM_PYTHON=~/.venvs/5gcityverse-onprem/bin/python
pip install -r backend/onprem/operations/deployment/requirements.txt
(cd frontend && npm ci)
```

### AI API key

1. Copy `.env.example` to `.env`.
2. Set `OPENAI_API_KEY`. Leave `OPENAI_MODEL=gpt-5.5`; the native profile rejects other values.

### Prepare the reference city on the Kubernetes node

Use a fresh private working directory for a new deployment. Keep it for restart
and teardown. Run the following in the same Bash session from the repository
root. Set `CITYVERSE_GNB_ARTIFACT_DIR` to the absolute directory containing the
registration-pair OCI archive, source, test results and build receipt. Both
the gNB and UE use that pair. To build one, use the `build ue` recipe and its
declared inputs in the [image manifest](infrastructure/onprem/images.yaml).
The node also needs the immutable images referenced by the rendered workloads.
The reference AMF, AUSF and traffic manager are locally distributed. Obtain the
exact OCI archives from your deployment's image provider before installing on
a new node. The [AMF build and export recipe](backend/onprem/images/amf-upstream-image/README.md)
requires its pinned local runtime base. Follow the [AMF import commands](infrastructure/onprem/README.md#local-native-images)
for the membership-capable image. Its manifest is
`sha256:e0d16154d3dbaf6138bf6e56490bc06db45cba519cad949300f0e943ffe3ba5b`.
Set `CITYVERSE_TRAFFIC_MANAGER_ARCHIVE` to the Linux amd64 OCI archive with
native census, continuous workload control and the patched iperf3 3.21 clock.
To build it locally, follow the [traffic manager packaging recipe](backend/onprem/traffic_manager/README.md#package-the-reference-image).

If building the reference pair locally, supply the paths requested by the
[registration image recipe](backend/onprem/images/fru-registration-image-v1/build.py):

```bash
python infrastructure/onprem/scripts/build-images.py build ue --apply \
  --build-root "$HOME/cityverse-images" \
  --input source_repo="$RAN_SOURCE" --input base_oci="$BASE_OCI" --input base_sha256="$BASE_SHA256" \
  --input go="$GO_BINARY" --input module_cache="$GO_MODULE_CACHE"
export CITYVERSE_GNB_ARTIFACT_DIR="$HOME/cityverse-images/ue"
```

```bash
set -e
umask 077
export KUBECONFIG=/etc/kubernetes/admin.conf
export CITYVERSE_PYTHON="$(command -v python)"
: "${CITYVERSE_GNB_ARTIFACT_DIR:?set the registration-pair build directory}"
: "${CITYVERSE_TRAFFIC_MANAGER_ARCHIVE:?set the traffic-manager OCI archive path}"
CITY="$PWD/infrastructure/onprem/examples/city-20ue"
WORK=$(mktemp -d -p "$HOME" cityverse-20ue.XXXXXXXX)
echo "Deployment directory: $WORK"
STATE=$(sudo mktemp -d /var/lib/cityverse-20ue-XXXXXXXX)
echo "Private runtime state: $STATE"
CONTEXT=$(sudo kubectl --kubeconfig "$KUBECONFIG" config current-context)
# For the reference single-node cluster. On a larger cluster, select the target explicitly.
NODE=$(sudo kubectl --kubeconfig "$KUBECONFIG" --context "$CONTEXT" get nodes -o json |
  python -c 'import json,sys; node, = json.load(sys.stdin)["items"]; print(node["metadata"]["labels"]["kubernetes.io/hostname"])')
docker build --platform linux/amd64 -t cityverse/smf:managed-session-qos backend/onprem/images/smf-image
docker save -o "$WORK/managed-smf.tar" cityverse/smf:managed-session-qos
python infrastructure/onprem/scripts/build-images.py values \
  --native-pair-dir "$CITYVERSE_GNB_ARTIFACT_DIR" --require-serving-cell-identity \
  --managed-smf-archive "$WORK/managed-smf.tar" \
  --traffic-manager-archive "$CITYVERSE_TRAFFIC_MANAGER_ARCHIVE" \
  --hostname "$NODE" --output "$WORK/values.yaml"
python "$CITY/generate.py" materialize --context "$CONTEXT" --values "$WORK/values.yaml" --output "$WORK/city"
export CITYVERSE_CITY_INPUTS_FILE="$WORK/city/city-inputs.json"
bash infrastructure/onprem/scripts/render.sh --city "$WORK/city/city.json" \
  --values "$WORK/values.yaml" --output "$WORK/render"
```

Run the image tool's printed import and tag commands on the target node
for the registration pair, traffic manager and managed SMF. The commissioning plan checks
the local image references against containerd's CRI inventory, including the
traffic manager used by the scenario receiver. For local images it checks the
canonical tag used by containerd to start a container, including archive tags
for digest-only workloads. The generated imports create and verify both the
fully qualified tag and the digest alias with the CRI managed label. The reference SMF
provides the Unix socket that the backend uses for an authorized QoS change.
For a clean replay on the same node, keep these immutable images in containerd
and reuse their verified archives and registration-pair build directory. After
teardown, create a new `WORK` and `STATE` and run the city, render and
commissioning steps again. Each run collects its own object identities and
network evidence.

### Commission the network and start the applications

Run the plan on the target node. Use the same context, node, chart and city
inputs throughout. The deployment-sources files bind this city's exact
workloads to their observations and ownership records.
On the reference N6 subnet, commissioning reserves `172.22.61.254/32` on
the project-owned dummy interface with host scope. This lets the Linux host
forward packets from the shared UPF to the receiver Pod with reverse-path
filtering enabled. Decommissioning verifies and removes the original interface.

```bash
commission=(sudo "$CITYVERSE_PYTHON" -m backend.onprem.operations.deployment.commission_city
  --city-inputs "$CITYVERSE_CITY_INPUTS_FILE" --commission-template "$WORK/city/commission-template.json"
  --chart "$WORK/render/cityverse-onprem-0.2.0.tgz" --state-dir "$STATE"
  --kubeconfig "$KUBECONFIG" --node "$NODE" --credentials "$CITY/commission/credential-groups.json"
  --gnb-artifact "$CITYVERSE_GNB_ARTIFACT_DIR" --ue-artifact "$CITYVERSE_GNB_ARTIFACT_DIR")
"${commission[@]}"
"${commission[@]}" --apply
# Enable the local operator's measured QoS experiment for this installation.
sudo install -d -m 0700 "$STATE/journals/qer-campaign"
```

Start the native applications as the owner of the private state. The launcher
loads the project's `.env`. Use the generated `operator.env` for the matching
host settings. The launcher prints the frontend and backend URLs.

```bash
sudo env ONPREM_PYTHON="$CITYVERSE_PYTHON" PATH="$PATH" bash -c '
  set -e
  unset CITYVERSE_CITY_INPUTS_FILE
  source "$1/operator.env"
  ./scripts/setup.sh --check --env-file .env --native-environment "$1/environment.json" --deep
  ./scripts/setup.sh --start --native-environment "$1/environment.json" \
    --state-file "$1/runtime.json" --readiness-timeout 420
' bash "$STATE"
```

The [native launcher guide](docs/onprem-launchers.md)
describes the environment, state file, ports, logs and identity-checked stop
commands. The plain `./scripts/setup.sh --start` mode is available for an application-only
UI check.

**Environment variables for native mode**

| Variable | Source |
|---|---|
| `CITYVERSE_ONPREM_RUNTIME`, `CITYVERSE_ONPREM_EVIDENCE_MODE`, `CITYVERSE_ONPREM_UE_MUTATIONS_ENABLED`, `CITYVERSE_ONPREM_SCENARIO_ROUNDS_ENABLED`, `CITYVERSE_ONPREM_RAN_BACKEND`, `CITYVERSE_ONPREM_PROFILE` | Set by the launcher in native mode. Do not set them by hand. Without `CITYVERSE_ONPREM_SCENARIO_ROUNDS_ENABLED=true`, starting a scenario returns `503 scenario.runtime_unavailable`. |
| `CITYVERSE_BOOTSTRAP_COMMISSION_FILE`, `CITYVERSE_DEPLOYMENT_SOURCES_FILE`, `CITYVERSE_OBSERVATION_SOURCES_FILE`, `CITYVERSE_CITY_INPUTS_FILE`, `CITYVERSE_HOST_ADMISSION_POLICY_FILE`, `CITYVERSE_ONPREM_UE_STATE_FILE`, `CITYVERSE_LOCAL_STATE_FILE` | Written to `environment.json` by `native_runtime --stage-sources`. Pass that file with `--native-environment`. Without the city inputs the demand catalog returns `503`; without the commission and deployment sources scenario admission reports `configured: false`. |
| `KUBECONFIG` | You set it. Path to the cluster kubeconfig. |
| `CITYVERSE_INTENT_CONFIG_FILE` | The generated operator environment selects the commissioned intent policy, including QoS targets, budgets and AI iteration limits. |
| `CITYVERSE_DEMAND_CATALOG_FILE` | The generated operator environment selects the demand catalog and scenario positions for this city revision. |
| `CITYVERSE_ONPREM_CITY_INFRASTRUCTURE_POLICY_FILE`, `CITYVERSE_ONPREM_POLICY_JOURNAL_INVENTORY` | The generated operator environment selects the host infrastructure policy and journal inventory. |
| `OPENAI_API_KEY`, `OPENAI_MODEL=gpt-5.5` | You set them in `.env`. |
| `CITYVERSE_ONPREM_QOS_MAX_OFFERED_KBPS` | Optional. Per-direction generator ceiling, 1..400000, default `10000`. |

AI decisions need all three of `OPENAI_API_KEY`, `budgets` and the
`scenario_ai_iteration` policy. If one is missing, **執行本輪 AI 決策** is blocked (`scenario.ai_managed_policy_not_configured` or
`scenario.ai_iteration_policy_required`) and the UI only shows `scenario.ai_blocked`.
Template values starting with `REPLACE_` count as unfilled.

**Open the UI.** The launcher prints the frontend and backend URLs:
frontend `http://127.0.0.1:5173`, backend `http://127.0.0.1:8000`
(`localhost` also works). Change them with `--frontend-port` and `--backend-port`.
With the commands above, logs are in `$STATE/logs/` and process state is in
`$STATE/runtime.json`. The command allows seven minutes for the initial
frontend production build and for each service to answer its startup check.

**One-command start.** Set the three paths below to the gNB build artifacts, traffic-manager archive and WebConsole credentials file. Optionally pass `--smf-archive FILE` to reuse a verified SMF archive. `scripts/setup.sh` runs everything from
building images to a verified 20-of-20 registration. It uses scripts/onprem/init-city.sh
for image preparation, city rendering and infrastructure commissioning, then checks the
environment, starts the applications, provisions subscribers and registers UEs in batches. It
asks for sudo once and needs no manual **由伺服器核對並繼續註冊** clicks. A
`--yes` run is unattended. On-prem is the default target. Pass --onprem as the first argument to select it explicitly.

```bash
sudo ./scripts/setup.sh --gnb-artifact-dir "$CITYVERSE_GNB_ARTIFACT_DIR" --traffic-manager-archive "$CITYVERSE_TRAFFIC_MANAGER_ARCHIVE" --webconsole-credentials "$CITYVERSE_ONPREM_WEBCONSOLE_CREDENTIALS_FILE" --yes
```

It prints a new `WORK` and `STATE` directory for each cold start. Pass the
`STATE` directory to `scripts/destroy.sh` to stop and remove the
deployment (see [Stop and remove the deployment](#stop-and-remove-the-deployment)).
Measured on the reference WSL2 node: a cold start takes about 28 minutes
(27 min 31 s measured), of which the batched registration of 20 UEs takes about
4 minutes and the 15 infrastructure targets about 18 to 21 minutes. The manual
steps below describe what the script automates and remain valid for step-by-step
operation.

**Run a scenario.** On the city map, expand the network status notice above
the demand editor and select **查看網路初始化狀態**. If the initialization
screen is already open, check its bootstrap result directly.
When the UI offers **由伺服器核對並繼續註冊**, use it to request reconciliation.
The status endpoint `GET /api/city/bootstrap-status` reads progress. During a
cold start the backend creates workloads in dependency order and verifies
each write. If the browser disconnects, reopen the status view. A
`bootstrap-operation-in-progress` response means the current operation is
still running. Use the reconciliation button when the server requests an
ownership readback.

On a fresh database, after requesting bootstrap in the browser, run the
following in the original deployment shell. The subscriber command waits up
to 90 minutes for WebConsole and then provisions the 20 commissioned identities. Set
`CITYVERSE_ONPREM_WEBCONSOLE_CREDENTIALS_FILE` to the private JSON file
containing the WebConsole account's `username` and `password`.
If you have the account details and need to create the file, run this once
from the deployment shell. Enter the password at the hidden prompt.

```bash
export CITYVERSE_ONPREM_WEBCONSOLE_CREDENTIALS_FILE="$WORK/webconsole-login.json"
python -c 'import getpass,json,sys
with open(sys.argv[1], "x") as stream:
    json.dump({"username": input("WebConsole username: "), "password": getpass.getpass("WebConsole password: ")}, stream)' \
  "$CITYVERSE_ONPREM_WEBCONSOLE_CREDENTIALS_FILE"
```

```bash
: "${CITYVERSE_ONPREM_WEBCONSOLE_CREDENTIALS_FILE:?set the WebConsole credentials file}"
sudo env KUBECONFIG="$KUBECONFIG" \
  CITYVERSE_ONPREM_WEBCONSOLE_CREDENTIALS_FILE="$CITYVERSE_ONPREM_WEBCONSOLE_CREDENTIALS_FILE" \
  "$CITYVERSE_PYTHON" -m backend.onprem.operations.provisioning.subscribers \
  --commissioned-environment "$STATE/environment.json" --wait-for-webconsole 5400 --apply
```

Verify the subscriber readback covers 20 identities. Reconcile again in the
UI and wait for `state: ready` and 20 registered UEs before starting traffic.

The city map reads its positions and tiers from the compiled catalog served
by `GET /api/scenarios/service-profiles`. Check that the map lists four gNBs,
one Central, two Distributed and four Edge sites. These icons show configured
locations. Verify resident registration and serving cells in the bootstrap
and scenario views.

1. In **全城需求**, add one resident with the eMBB service. Select the UDP uplink profile (1,200,000 bps), **基本** (1,000,000 bps receiver target) and **僅觀測連線狀態**. The reference catalog measures continuity in this mode. Press **保存全城需求** and **凍結已保存需求**.
2. Press **啟動凍結情境**. Wait for PDU establishment, application readiness and fresh receiver evidence. If the workspace offers **核對現有應用並繼續啟動**, use it to resume the application on the same frozen round and PDU. **查詢原情境啟動結果** reads its current status.
3. To exercise an actual QoS bottleneck, follow the [single-session QoS experiment](infrastructure/onprem/examples/city-20ue/operator/qer-campaign.md) before requesting AI. It first measures this PDU at full rate, then the operator applies the experiment's 350 kbps uplink limit. Press **執行本輪 AI 決策** and check the model's decision, authorization, native QER readback and receiver measurements. Retire the operator claim as described in the experiment. With a healthy network the AI may keep the current settings.
4. To switch, press **建立下一情境需求**, select a second resident and save, freeze and start that demand. Check the first round's release and the second round's receiver measurements against their respective IDs. To finish, press **結束這個情境** and verify that the active round's traffic and application are released. Compatible registrations and PDU sessions may carry over.

If startup pauses, use the recovery control offered for that round. **重新檢查
ue-001 到接收端的連線** requests one new connectivity check after an earlier
probe ended without a result. **核對此接收端量測** reads the existing job's
receiver record. **接回執行中的流量** checks that the same job is still running
and obtains fresh measurements before resuming its lifecycle. The UI names
the selected UE for connectivity checks.

If AI pauses with an unknown decision, read the reason shown in the workspace.
After resolving it, use **重新執行本輪 AI 決策** if the server offers a retry.
This requests a new discussion for the same scenario and can incur model usage.
**查詢原情境啟動結果** only reads the existing result.

Ending a round can take several minutes while the backend checks the sender,
receiver and retained connections. After a restart, reopen the same round.
If **繼續原情境清理** appears, it resumes the recorded stop request and its
remaining cleanup steps.

An external OpenAI key and subscriber AKA credentials serve their own services.
Local resource, SMF inventory and traffic management need no operation token.

### Stop and remove the deployment

One command does the whole sequence below and verifies the cleanup. It refuses
while a scenario round is active, so end the round in the UI first:

```bash
sudo ./scripts/destroy.sh --state-dir "$STATE" --yes
```

`--allow-active-round` skips that check and is only for a round that cannot be
ended from the UI. The manual steps follow.

End the active scenario in the UI and verify its traffic and application
release while the backend is running. If you started separate resource
controllers, stop them using their [recorded process identities](docs/onprem-launchers.md#stop-applications-and-controllers).
Stop the launcher with its original state file, review the cleanup plan and
then apply it. Keep the private state directory for the ownership records,
local data, logs and credentials.
The launcher gives its backend up to 420 seconds to finish native observations
and record shutdown. `--shutdown-timeout` changes that interval.

```bash
sudo env ONPREM_PYTHON="$CITYVERSE_PYTHON" ./scripts/stop.sh --state-file "$STATE/runtime.json"
cleanup=(sudo "$CITYVERSE_PYTHON" -m backend.onprem.operations.deployment.decommission_city
  --state-dir "$STATE" --kubeconfig "$KUBECONFIG")
"${cleanup[@]}"
"${cleanup[@]}" --apply
```
