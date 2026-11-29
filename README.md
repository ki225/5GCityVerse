# 5GCityVerse

5GCityVerse is a 5G network experimentation platform that combines smart city scenarios, an AI orchestrator, and free5GC. City scenarios allocate existing simulated residents and start their traffic so operators can observe network behavior under different service requirements and experiment with AI driven resource changes.

![](./src/img/image.png)

## Architecture

The backend shares one Kubernetes list/watch cache for Pods, Services, Endpoints, Deployments, StatefulSets, ReplicaSets and Nodes. The dashboard combines that cache with SQLite registration results, scenario progress and receiver measurements. A health request reads the current summary without running native commands.

1. Bootstrap starts independent core workloads and gNBs in waves. Once WebConsole is available, setup provisions the subscribers and submits the resident UEs for concurrent registration.
2. In the scenario workspace, select residents, their positions, service and quality targets. Save and freeze the revision, then start the scenario. Each demand runs its own placement, attachment, PDU selection, application startup and traffic pipeline. Resource locks serialize work on the same UE or network interface.
3. On a running round the AI loop discusses conditions, selects a supported action, executes it and compares subsequent receiver intervals. The workspace exposes the decision and measurement history and supports manual retry. End stops the round's jobs and removes its applications while retaining resident registrations.

See the [backend module guide](backend/onprem/README.md) and [API routes](backend/onprem/api/README.md). The [runtime action catalog](backend/onprem/runtime/scenarios/decision_actions.py) derives the available actions from the configured providers and running deployment.

## On-prem deployment

The reference city has **20 residents, four gNBs and seven logical sites**
(one Central, two Distributed and four Edge). Residents are assigned round-robin:
UEs 001–004 use gNBs 1–4 respectively, and that pattern repeats through UE 020,
giving each gNB five residents. Central hosts AMF, AUSF, UDM,
UDR, NRF, SMF, PCF and NSSF, plus one initial shared UPF. MongoDB and WebUI
are platform dependencies. Distributed and Edge sites start without UPFs.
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
continuous workload control and the patched iperf3 3.21 clock.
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
provides the Unix socket that the backend uses for a direct session QoS change.
For a clean replay on the same node, keep these immutable images in containerd
and reuse their verified archives and registration-pair build directory. After
teardown, create a new `WORK` and `STATE` and run the city, render and
commissioning steps again. Each run has its own state directory.

### Commission the network and start the applications

Run the plan on the target node. Use the same context, node, chart and city
inputs throughout. Commissioning writes the rendered workload plan and configuration for the backend.
On the reference N6 subnet, commissioning reserves `172.22.61.254/32` on
the project-owned dummy interface with host scope. This lets the Linux host
forward packets from the shared UPF to the receiver Pod with reverse-path
filtering enabled. Decommissioning verifies and removes the original interface.

```bash
commission=(sudo "$CITYVERSE_PYTHON" -m backend.onprem.operations.deployment.commission_city
  --city-inputs "$CITYVERSE_CITY_INPUTS_FILE" --commission-template "$WORK/city/commission-template.json"
  --chart "$WORK/render/cityverse-onprem-0.2.0.tgz" --state-dir "$STATE"
  --kubeconfig "$KUBECONFIG" --node "$NODE" --credentials "$CITY/commission/credential-groups.json"
  --gnb-artifact "$CITYVERSE_GNB_ARTIFACT_DIR")
"${commission[@]}"
"${commission[@]}" --apply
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
| `CITYVERSE_ONPREM_RUNTIME`, `CITYVERSE_ONPREM_UE_MUTATIONS_ENABLED`, `CITYVERSE_ONPREM_SCENARIO_ROUNDS_ENABLED`, `CITYVERSE_ONPREM_RAN_BACKEND`, `CITYVERSE_ONPREM_PROFILE` | Set by the launcher in native mode. Do not set them by hand. Without `CITYVERSE_ONPREM_SCENARIO_ROUNDS_ENABLED=true`, starting a scenario returns `503 scenario.runtime_unavailable`. |
| `CITYVERSE_BOOTSTRAP_COMMISSION_FILE`, `CITYVERSE_DEPLOYMENT_SOURCES_FILE`, `CITYVERSE_OBSERVATION_SOURCES_FILE`, `CITYVERSE_CITY_INPUTS_FILE`, `CITYVERSE_ONPREM_UE_STATE_FILE`, `CITYVERSE_LOCAL_STATE_FILE` | Written to `environment.json` by `commission_city`. Pass that file with `--native-environment`. The files supply the configured catalog, workload plan and database locations. |
| `KUBECONFIG` | You set it. Path to the cluster kubeconfig. |
| `CITYVERSE_INTENT_CONFIG_FILE` | The generated operator environment selects the session and scaling providers, policy catalog and AI iteration limits. |
| `CITYVERSE_DEMAND_CATALOG_FILE` | The generated operator environment selects the demand catalog and scenario positions for this city revision. |
| `OPENAI_API_KEY`, `OPENAI_MODEL=gpt-5.5` | You set them in `.env`. |

The AI runner uses the configured model and the iteration count and interval in `scenario_ai_iteration`.

**Open the UI.** The launcher prints the frontend and backend URLs:
frontend `http://127.0.0.1:5173`, backend `http://127.0.0.1:8000`
(`localhost` also works). Change them with `--frontend-port` and `--backend-port`.
With the commands above, logs are in `$STATE/logs/` and process state is in
`$STATE/runtime.json`. The command allows seven minutes for the initial
frontend production build and for each service to answer its startup check.

**One-command start.** Set the three paths below to the gNB build artifacts, traffic-manager archive and WebConsole credentials file. Optionally pass `--smf-archive FILE` to reuse a verified SMF archive. `scripts/setup.sh` runs everything from
building images to a verified 20-of-20 registration. It uses scripts/onprem/init-city.sh
for image preparation, city rendering and infrastructure commissioning, then checks the
environment, starts the applications, provisions missing subscribers and submits all 20 UEs together. It
asks for sudo once. A
`--yes` run is unattended. On-prem is the default target. Pass --onprem as the first argument to select it explicitly.

```bash
sudo ./scripts/setup.sh --gnb-artifact-dir "$CITYVERSE_GNB_ARTIFACT_DIR" --traffic-manager-archive "$CITYVERSE_TRAFFIC_MANAGER_ARCHIVE" --webconsole-credentials "$CITYVERSE_ONPREM_WEBCONSOLE_CREDENTIALS_FILE" --yes
```

It prints a new `WORK` and `STATE` directory for each cold start. Pass the
`STATE` directory to `scripts/destroy.sh` to stop and remove the
deployment (see [Stop and remove the deployment](#stop-and-remove-the-deployment)).
Setup records the bootstrap and registration stage times in `$WORK/setup.log`.
Open the network status notice on the city map to view the result.

For a manual cold start, submit one empty POST to `/api/city/start-bootstrap`.
Poll `GET /api/city/bootstrap-status`. When `webConsoleReady` becomes true,
run subscriber provisioning in the original deployment shell. The remaining
infrastructure can start while it runs. Set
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
  --commissioned-environment "$STATE/environment.json" --apply
```

After subscriber provisioning succeeds and `infrastructureReady` becomes true,
send one JSON POST to the same bootstrap endpoint. Set `ueIds` to the array of
all 20 `ueId` values in the status response's `perUe` list. Poll bootstrap
status until `state` is `ready` and `registeredUes` is 20. Each failed UE has
its own reason in `perUe`.

The city map reads its positions and tiers from the compiled catalog served
by `GET /api/scenarios/service-profiles`. Check that the map lists four gNBs,
one Central, two Distributed and four Edge sites. These icons show configured
locations. Verify resident registration and serving cells in the bootstrap
and scenario views.

1. In **全城需求**, add one resident with the eMBB service. Select the UDP uplink profile (1,200,000 bps), **基本** (1,000,000 bps receiver target) and **僅觀測連線狀態**. The reference catalog measures continuity in this mode. Press **保存全城需求** and **凍結已保存需求**.
2. Press **啟動凍結情境**. Follow each UE through PDU establishment and application readiness to `traffic-active`. The scenario view shows the receiver’s measured rate and packet counts.
3. Follow the automatic decision cycles in the workspace. Inspect the action readback and subsequent receiver interval for each applied change.
4. To switch, press **建立下一情境需求**, select a second resident and save, freeze and start that demand. Check the first round's release and the second round's receiver measurements against their respective IDs. To finish, press **結束這個情境** and verify that the active round's traffic and application are released. Compatible registrations and PDU sessions may carry over.

After a restart, reopen the round to follow its recorded progress. Use **執行本輪 AI 決策** to request another decision.

### Stop and remove the deployment

One command does the whole sequence below and verifies the cleanup. It refuses
while a scenario round is active, so end the round in the UI first:

```bash
sudo ./scripts/destroy.sh --state-dir "$STATE" --yes
```

`--allow-active-round` skips that check and is only for a round that cannot be
ended from the UI. The manual steps follow.

End the active scenario in the UI and verify its traffic and application
release while the backend is running. Stop the launcher with its original state file, review the cleanup plan and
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
