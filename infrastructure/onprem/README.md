# On-prem infrastructure as code

For the 20-UE, four-gNB reference deployment, follow the
[on-prem deployment procedure](../../README.md#on-prem-deployment).
`commission_city` prepares the host dependencies for the native backend,
which creates the 15 baseline workloads. The full Helm installation described
below is a separate deployment mode.

## Historical migration status (2026-11-16)

The compiler validates the selected city inputs and compares the complete
rendered configuration with them. It does not require operator-approved file
or source-code hashes. Select input paths through `CITYVERSE_CITY_INPUTS_FILE`;
see [the input contract](city_compiler/reference/INPUTS.md). Private registry login support
is removed from post-rendered workloads; images are public or locally imported.
The [native pair reference](reference/NATIVE_PAIR.md) describes artifact validation.
Zero-capacity undeployed sites remain in inventory but are blocked candidates.
Fresh independent verification of these fixes is still pending.

The bootstrap chart compiles central core + one `upf-shared` + the deployed gNBs:
`bootstrap.selectedGnbId` always, plus every gNB the runtime profile lists in
`gnbTransports` (compiled to `bootstrap.additionalGnbIds`). Other site/gNB
declarations remain catalog entries.
The old persistent per-slice N6 application template has been removed. Scenario
applications must be created by the separate scenario-owned application executor;
that integration is not complete. Do not use the older commissioning examples
below as a successful deployment recipe.

The user has approved the central cap increase to **2300m**; the explicitly
selected metre example uses it (2210m/2008Mi baseline). AI cannot change site caps. Explicit
2200m configurations remain rejected. Deployment is still capability-blocked:

- A multi-S-NSSAI configuration is not evidence that the pinned image implements
  it. `bootstrap.ranBuildReceipt` was removed after independent review proved
  that a self-authored values/ConfigMap receipt could bypass the earlier gate.
  It is no longer an accepted configuration field or a source of trust.
- `CITYVERSE_GNB_ARTIFACT_DIR` selects the local build artifact. There are no
  manually approved receipt/test hashes. This does not bypass image integrity
  or actual offline native capability checks.
- Verification checks all OCI blobs/descriptors/diffIDs, manifest/image identity,
  replacement binary, artifact source/patch consistency, and actual test
  evidence. Current repository source hashes are not approval gates. Verified
  OCI binary bytes are then executed
  in a temporary directory with the offline `--validate-config` CLI. It validates
  the actual rendered RAN configuration and rejects an empty service list.
  `offline_artifact_verified` does not mean NGAP association, deployment or UE
  registration succeeded. No import, push or rollout occurs during verification.

`render.sh` is explicitly offline preview: it may export the capability-blocked
manifest after other validations, but normal post-render install/upgrade refuses
it. Never set `CITYVERSE_OFFLINE_PREVIEW=1` for deployment, or omit the required
post-renderer. This is not a cluster admission policy.

`render.sh` now requires an explicit `--city` input. The split `city_compiler`
package validates the existing CityDefinition/ProfileCatalog before generating
Helm values, retains their digests, and emits metre-based inventory. Raw chart
defaults have no city and fail closed. The [example](examples/metre-city/README.md)
uses the approved 24 km geometry with central at (12000,12000) m, but **zero UE
is a test fixture**, not an approved real migration population. The
[20-UE example](examples/city-20ue/README.md) is a generated, count=20 city with
configurable gNB count, the free5GC public test roster and commission templates;
it is example input, not an approved live roster. There is no
active chart km fallback. Legacy backend/API/spatial consumers still require
separate migration; this compiler alone is not full runtime integration.
The install post-renderer requires a compiled `bootstrap.nativePair` and a
locally verified registration-pair artifact. The metre-city runtime selects
the pair and its deferred-PDU timeout. Supply the matching artifact and city
inputs as described in the [metre-city example](examples/metre-city/README.md).
No real UE, registration-only bootstrap, application lifecycle, or session HA
acceptance has been performed.

## Shutdown and remove the project network

First stop the owned backend/frontend and resource controllers using the
[application shutdown guide](../../docs/onprem-launchers.md#stop-applications-and-controllers).
The following removes the dedicated `free5gc-onprem` deployment and, when
present and explicitly identified, the project's old isolated device canary.
It never resets kubeadm, deletes kube-system, prunes Docker or shuts down Ubuntu.
Run from this repository inside Ubuntu. Reading this deployment's admin
kubeconfig and root-owned state requires `sudo`.

```bash
KUBECONFIG_FILE=/etc/kubernetes/admin.conf
KUBE_CONTEXT="$(sudo kubectl --kubeconfig "$KUBECONFIG_FILE" config current-context)"
mkdir -p .tmp/onprem
RAW_POD_INVENTORY=$(mktemp "$PWD/.tmp/onprem/pods-before-cleanup.XXXXXX.json")
# Retain identities only, never Pod environment values. Save this path for repeats.
sudo crictl --runtime-endpoint unix:///run/containerd/containerd.sock pods -o json | \
  python3 -c 'import json,sys; x=json.load(sys.stdin); print(json.dumps({"kind":"List","items":[{"metadata":{k:p["metadata"][k] for k in ("name","uid","namespace")}} for p in x["items"] if p["metadata"]["namespace"] in {"free5gc-onprem","cityverse-device-canary"}]}))' > "$RAW_POD_INVENTORY"
POD_INVENTORY="${RAW_POD_INVENTORY%.json}.normalized.json"
python3 infrastructure/onprem/scripts/normalize-pod-inventory.py \
  --input "$RAW_POD_INVENTORY" --output "$POD_INVENTORY" \
  --provenance "${RAW_POD_INVENTORY%.json}.normalization.json"
MAIN_UID=$(sudo kubectl --kubeconfig "$KUBECONFIG_FILE" --context "$KUBE_CONTEXT" \
  get namespace free5gc-onprem --ignore-not-found -o jsonpath='{.metadata.uid}')
CANARY_UID=$(sudo kubectl --kubeconfig "$KUBECONFIG_FILE" --context "$KUBE_CONTEXT" \
  get namespace cityverse-device-canary --ignore-not-found -o jsonpath='{.metadata.uid}')
CANARY_ARGS=()
if [[ -n "$CANARY_UID" ]]; then CANARY_ARGS=(--canary-uid "$CANARY_UID"); fi
sudo bash infrastructure/onprem/scripts/teardown.sh \
  --kubeconfig "$KUBECONFIG_FILE" --context "$KUBE_CONTEXT" \
  --namespace free5gc-onprem --namespace-uid "${MAIN_UID:-already-absent}" \
  "${CANARY_ARGS[@]}" --delete-retained-pv-definitions \
  --remove-stopped-sandboxes --pod-inventory "$POD_INVENTORY" --apply
sudo bash infrastructure/onprem/scripts/remove-host-network.sh \
  --kubeconfig "$KUBECONFIG_FILE" --context "$KUBE_CONTEXT" \
  --disable-autostart --apply
```

Without `--apply`, both scripts only check scope. `teardown.sh` validates the
exact namespace UID and `cityverse.io/platform=kubeadm`; the optional canary
also requires `cityverse.io/managed-by=isolated-device-ran`. It uninstalls only
Helm releases in that namespace and normally waits for both namespaces to
disappear. The standard deployment owns the `cityverse` Helm release; any
remaining project workloads are removed by namespace deletion. An already absent namespace is a safe
no-op. You can rerun with the UID saved in the before-inventory; the literal
`already-absent` is accepted only when the main namespace actually does not
exist, and cannot authorize deletion of a present namespace.

`--remove-stopped-sandboxes` removes only NOTREADY CRI sandboxes whose Pod UID/name/namespace match the retained inventory, after both project namespaces are absent. READY or unpinned project sandboxes cause refusal; shared sandboxes are never removed. The normalizer collapses only identical retained rows from repeated CRI attempts; conflicting UID metadata is rejected. Keep the raw capture, normalized inventory and SHA256 provenance. Reuse that `$POD_INVENTORY` for repeated cleanup; do not replace it with an empty inventory after deletion.

Namespace removal deletes its PVCs. `--delete-retained-pv-definitions` additionally
removes only project `Retain` local PV API objects after namespace deletion,
checking PV UID, original claim UID, `Released` state, local path and node
affinity. **It retains the actual `/var/lib/cityverse-mongodb` and
`/var/lib/cityverse-af-callback` data directories**, host SQLite DBs, logs, tokens,
source and test evidence. Recreate the PV/PVC definitions from the deployment
manifests when installing again; old claimRef UIDs are not left blocking new
claims. Omit this flag to retain PV definitions, but then explicitly reconcile
their old claim references before reinstalling.

`remove-host-network.sh` requires both project namespaces absent and refuses
any remaining NAD that uses a target parent. It checks exactly ten `cv-n2`,
`cv-n4`, `cv-n3-*`, `cv-n6-*` dummy parents and four `cv-gw-*` ipvlan gateways,
including gateway parent ifindex, before removal. It leaves primary CNI bridges,
nonproject network namespaces, global `ip_forward`, untagged Docker forwarding
rules and unrelated routes intact. Normal Kubernetes CNI deletion removes the
project Pod networks and their N3 `c170:` qdiscs; the script never erases the
entire host-local lease directory. Missing target links are a safe no-op.

On this Ubuntu host, the dedicated
`5gcityverse-secondary-links.service` recreates those links at boot.
`--disable-autostart` verifies its exact systemd FragmentPath, Description,
ExecStart, root ownership and lack of requiring units, then disables/stops only
that unit. This prevents a host restart from recreating the lab links.
Shared kubelet/containerd/networking units are not masked. To intentionally
rebuild this existing Ubuntu host, first verify the same unit ownership:

```bash
sudo systemctl show 5gcityverse-secondary-links.service \
  -p FragmentPath -p Description -p ExecStart -p RequiredBy
# Only for the root-owned /etc/systemd/system/5gcityverse-secondary-links.service
# running /usr/local/sbin/5gcityverse-secondary-links, with no RequiredBy users:
sudo systemctl enable --now 5gcityverse-secondary-links.service
```

Then follow the installation guide to restore the project namespace/PVs/network
workloads. The retained host unit also ensures the pinned control-plane address
on this particular host; it is not part of a generic physical-site install.
If the shared API is offline, verify Kubernetes after the original control
plane is ready; a refused API connection is not evidence that a namespace was
deleted.

Requirements REQ-T1..T4 and REQ-H1..H3: explicit cluster and UID fencing,
dedicated namespace scope, retained data and shared CNI protection. The scripts
use a minimal CLI pattern; `bash -n` and ShellCheck passed after correcting
SC1007 empty assignments.

This directory contains **Helm and Kustomize declarations, values, Bash deployment/teardown scripts, and a small configuration-only Python node-selector normalizer**. `Chart.yaml` depends directly on the official [free5gc-helm](https://github.com/free5gc/free5gc-helm) version `v4.2.2`, chart `1.1.7`; `upstream.lock.yaml` pins the Git revision. API source, Docker build contexts, and runtime controllers remain under `backend/`.

SMF management, session inventory and traffic management HTTP APIs use the local
network directly. Bootstrap and Helm require no management token Secrets or
mounts. Subscriber AKA credentials and the external OpenAI API key remain required
for their respective services.

## Required configuration

| Setting | Location in `values.yaml` |
| --- | --- |
| AMF, AUSF, NRF, PCF, UDM, UDR, and WebUI resources and node selectors | `free5gc.free5gc-<nf>.<nf>` |
| MongoDB resources, storage class, and node selector | `free5gc.mongodb` |
| SMF and NSSF resources and sites | `city.core` |
| Service S-NSSAI, DNN, and UE address pools (no deployment ownership) | `city.slices` |
| Declared gNB identities, metre coordinates, advertised services, resources | Compiled `city.gnbs`, `city.gnbResources` |
| One Central and any declared Edge/Distributed facilities | `city.sites` |
| Central bootstrap, the bootstrap gNB and any additional deployed gNBs | `bootstrap.centralSiteId`, `bootstrap.selectedGnbId`, `bootstrap.additionalGnbIds` |
| Per-gNB free-ran-ue `gnb.json` (unique gnbId/gnbName/N2/N3, shared AMF/UPF/PLMN/TAC) | `bootstrap.gnbConfiguration` (bootstrap gNB), `bootstrap.gnbConfigurations` (additional) |
| Shared UPF transport and resources | `profiles/shared-upf.yaml`, explicit overrides in `bootstrap.upf` |
| Directional N3 delays (not recalculated from coordinates) | ConnectivityProfile compiled into `city.n3Links` |

The standard upstream NF and MongoDB templates are reused, all placed at the bootstrap Central site. Custom SMF/NSSF configuration compiles the service catalog into one shared UPF with one PFCP identity and one N3 listener. All gNB declarations remain in inventory; the selected gNB and the `gnbTransports` gNBs become workloads.

### Multiple deployed gNBs

The runtime profile (`runtime.json`) may add `gnbTransports: {<gNB facility id>: {workload, networkIndex, n3Host}}`
next to `ranTransport` (which stays the bootstrap gNB's transport). The compiler
(`city_compiler/compiler.py`) requires declared gNB ids other than `bootstrap.gnbId`, unique
workload/networkIndex/n3Host across all deployed gNBs, both N3 directions for each in the
connectivity profile, and `ranResources x deployed gNB count` within `hostEnvelope.ranReserve`.
Each deployed gNB gets `networkIndex`/`n3Host` in `city.gnbs`, two `city.n3Links`, and its own
`gnb.json` from `deployment/ran_configuration.py`: gnbId `00035<networkIndex>`, N2
`172.22.2.<30+networkIndex>`, N3 `<n3Subnet>.<n3Host>`, all pointing at AMF `172.22.2.10`;
TAC stays `000001` for every gNB (one tracking area). `templates/ran.yaml` renders one
ConfigMap/Deployment/Service per entry of `cityverse.deployedGnbs` (`_bootstrap.tpl`);
`validate.yaml` rejects duplicate deployed ids/addresses; the virtual-sites inventory marks
cells `deployed`; the bootstrap contract ConfigMap lists `additionalGnbIds` and
`deployedGnbWorkloads`. Without `gnbTransports` the compiled values are byte-identical to the
single-gNB output. Checked by rendering the repo templates with Helm (free5gc subchart
dependency removed) for `examples/city-20ue`; not deployed to a cluster. Bootstrap creates no application/N6 receiver workload. The former per-slice UPF/N6 rendering path and slice-owned deployment fields are removed; stale fields are schema errors. Fixed network addresses still require one replica. Runtime scale-out requires unique identities/addresses, SMF admission and session handling; this chart is not session-aware autoscaling or HA. Enabling `city.transportDelay` produces a plan; **rendering or installing Helm does not run tc**.

Raw defaults are **blocked** without a validated city and an explicit digest-pinned gNB image (from the typed native-pair profile or an explicitly selected offline-test overlay); the old gNB image and six unused per-slice N3/N6 defaults are removed, so alternative transport names require explicit nonempty `networks` master mappings. The supplied example passes its approved 2300m capacity check but supplies neither an image nor approved native timeout budgets. `render.sh` enables `CITYVERSE_OFFLINE_PREVIEW=1` only inside its process; direct post-rendered installation rejects incomplete RAN coverage. Do not use that preview variable for installation.

## Local native images

The supported native UE now uses the exact accounting-clock iperf derivative
described in the [FreeRAN traffic image recipe](../../backend/onprem/images/fru-traffic-image/README.md).
It retains the original UE driver and launch configuration. This UE image is
separate from `images.gnb`; its private device profile must be freshly compiled.

Use `value.yaml` as the editable default image configuration. Upstream NF image
settings use `free5gc.free5gc-<nf>.<nf>.image.name` and `.tag` (include
`@sha256:...` in the tag); SMF/NSSF/UPF use `images.smf`, `images.nssf`,
and `images.upf` as complete references. `images.gnb` selects gNB Pods;
the separately commissioned native device profile selects the UE image.
The chart's `values.yaml` supplies operational defaults, not a city. With the
required `--city` argument, `render.sh` overlays `value.yaml`; explicit repeated
`--values` replace that default overlay
and are applied in order, last wins. Rendering rejects unpinned workload images
and writes the exact references to `selected-images.json` in its output directory.

The default AMF includes upstream PR #242, the SUPI ownership fix, the atomic
UE membership endpoint and the registered-list empty-array fix.

```yaml
free5gc:
  free5gc-amf:
    amf:
      image:
        name: docker.io/cityverse/amf
        tag: d2020abc-cas-membership-v1-oam-array@sha256:e0d16154d3dbaf6138bf6e56490bc06db45cba519cad949300f0e943ffe3ba5b
```

Build/export using the [AMF recipe](../../backend/onprem/images/amf-upstream-image/README.md),
then run this Bash block on each target node before commissioning. If your
provider supplied the exported archive, set `ARCHIVE` to that file and skip
the `tar` command.

```bash
set -euo pipefail
ARCHIVE=/tmp/amf-membership.oci.tar
tar -C /tmp/cityverse-amf-oci -cf "$ARCHIVE" oci-layout index.json blobs
sudo python3 infrastructure/onprem/scripts/import-local-image.py "$ARCHIVE" \
  docker.io/cityverse/amf@sha256:e0d16154d3dbaf6138bf6e56490bc06db45cba519cad949300f0e943ffe3ba5b
```

Even when the workload uses a digest alone, kubelet can resolve its CRI image
ID through the normalized archive tag during container creation. The importer
creates both records under `docker.io/cityverse/…`, checks their manifest and
labels both as CRI-managed. An existing alias for another digest stops the
import before it can change the alias. An identically pinned import can be
repeated. The commission plan checks the actual containerd records before
creating the namespace or workloads.
These local artifacts are not published to a remote registry;
missing imports cannot be fixed by pulling the tag from Docker Hub.

For the 20-UE deployment, build the managed-session QoS SMF and import the
registration pair, SMF and traffic manager with the commands printed by the
[root installation guide](../../README.md#prepare-the-reference-city-on-the-kubernetes-node).
The reference traffic manager is
`docker.io/cityverse/traffic-manager@sha256:96abe80109f4fadb56c188b5edb628753bfa1cfa460f65b7b77de3ec2764c8bd`.
Its native API supports process census, continuous workloads and application
echo probes. Its patched iperf3 3.21 supplies sender and receiver accounting
clocks. The UE and application profiles must identify the same build.
See the [traffic manager packaging recipe](../../backend/onprem/traffic_manager/README.md#package-the-reference-image)
for the OCI archive used to generate those pins on another node.

## Environment and rendering

The host environment is Ubuntu with existing kubeadm, primary CNI, Multus, ipvlan/static CNI binaries, compatible gtp5g and SCTP modules, and an available `cityverse-local` StorageClass. UPF hosts need `cityverse.io/gtp5g-ready=true`. Physical deployments must supply corresponding site labels and N2, N3, N4, and N6 networks. MongoDB copies a static Tini binary from an immutable linux/amd64 donor image; startup does not install Debian packages. The donor image must be available to the node; see [the donor verification and limitations](profiles/tini-donor.md).

1. Render the explicitly selected, zero-UE Ubuntu test example only with an explicit operational overlay containing a reviewed digest-pinned `images.gnb` and hostname (or a separately approved typed native-pair profile); the example alone is intentionally blocked:

```bash
CITYVERSE_PYTHON=.tmp/t01-implementation/linux-venv/bin/python \
  bash infrastructure/onprem/scripts/render.sh \
  --city infrastructure/onprem/examples/metre-city/city.json \
  --values /path/to/explicit-offline-operational-values.yaml
```

The Python environment must contain the project's msgspec and PyYAML dependencies;
the shown local environment is not automatically created by the script.
The script validates the city before output; without `--values` it reads `value.yaml` and resolves `hostname -s` without
querying Kubernetes (but no longer supplies a gNB image). It downloads the exact `upstream.lock.yaml` revision into
`${XDG_CACHE_HOME:-$HOME/.cache}/5gcityverse/free5gc-helm/<revision>` on its first
run. Later runs reuse this cache; dirty or mismatched checkouts are rejected,
never reset. Output is printed and saved under a new `.tmp/onprem-render/` run
directory each time; previous output is retained.

2. Optional: override a target hostname or use your own values:

```bash
# --hostname alone does not supply an image; this requires an explicit image-bearing typed profile.
bash infrastructure/onprem/scripts/render.sh --city /path/to/city.json --hostname my-kubernetes-node
bash infrastructure/onprem/scripts/render.sh --city /path/to/city.json --upstream /path/to/clean/free5gc-helm \
  --values /path/to/site-values.yaml --output /path/to/new-render-directory
```

`--values` replaces the Ubuntu overlay: precedence is chart `values.yaml`, then
each supplied operational file in CLI order (last wins), followed by validated
profile compilation. Overlays cannot replace city/bootstrap authority; only
`city.placement` is allowed within `city`. `--hostname` is only for the default
Ubuntu overlay and cannot combine with `--values`. The local hostname must match the
Kubernetes node's `kubernetes.io/hostname` label; use `--hostname` if it differs.
All logical sites are colocated on that one node; no extra physical capacity is
created. The former fixed-topology host-network creator has been removed.
A commissioned city host-network actuator is not supplied.

For a single-node lab, `scripts/create-host-network.sh` creates only the links
the rendered NADs name: `cv-n2`, `cv-n4`, `cv-n3-<slice>` and `cv-n6-<slice>` dummy
parents plus the `cv-gw-<slice>` ipvlan gateway (`172.22.6x.1/24`) that the UPF
uses as its N6 default route. The default slice is `embb`, matching the
shared-UPF profile and the `networks:` map in `values-01.yaml`. It is a read-only
plan unless `--apply` is given, refuses existing links of the wrong kind, and
only uses names that `remove-host-network.sh` removes. Run it before installing the
chart and again after a reboot (links are not persistent):

```bash
sudo bash infrastructure/onprem/scripts/create-host-network.sh                 # plan
sudo bash infrastructure/onprem/scripts/create-host-network.sh --apply         # create
```

It does not persist links, install a systemd unit, set `ip_forward` (unless
`--enable-ip-forward`) or change Docker iptables rules, and it is not an N3 delay
actuator. Verified only by `bash -n` and a stubbed `ip` dry run, not on a host.

The script checks the revision and clean working tree, strict lint, identical
results from two renders, and Kustomize. It outputs `runtime.yaml`, `Chart.lock`,
a chart package, `render-settings.yaml`, and the selected `values-01.yaml`
(additional files numbered in CLI order). Rendering neither connects to the
cluster. It requires Git, Helm, kubectl (local Kustomize only), Python 3 with
PyYAML, and standard Ubuntu shell utilities; rendering alone does not install the
required CNI, kernel modules, storage class, host links or images.

## Image build configuration

[`images.yaml`](images.yaml) declares every image the network uses: its role
(`ran`, `ue`, `5gc-nf`, `traffic`, ...), whether it is `built` by a repo builder or
`pinned` by digest in `values.yaml`, the pinned upstream commit, and the inputs the
builder needs. `scripts/build-images.py` reads it and only calls the existing
builders; it never pushes, imports or deploys. Local paths are passed on the
command line, not stored in the file.

```bash
python3 infrastructure/onprem/scripts/build-images.py list                 # roles, kinds, pinned digests
python3 infrastructure/onprem/scripts/build-images.py plan gnb --build-root /path/to/build \
  --input source_repo=/path/to/free-ran-ue --input base_oci=/path/to/gnb-base.oci.tar \
  --input base_sha256=<archive sha256> --input go=/path/to/go1.25.5/bin/go \
  --input module_cache=/path/to/go/pkg/mod                                  # add --apply via `build`
python3 infrastructure/onprem/scripts/build-images.py values --build-root /path/to/build \
  --hostname "$(hostname -s)" --output /path/to/operational-values.yaml
```

`gnb` builds `docker.io/cityverse/free-ran-ue` from upstream commit
`f5f7848585d69dabe2e2023de388833bb80e6581`, applies the project's reviewed
multi-slice patches and writes `free-ran-ue-service-slices.oci.tar` plus
`build-receipt.json`. `values` turns the receipt into
`images.gnb: docker.io/cityverse/free-ran-ue@sha256:<manifest digest>` and, with
`--hostname`, merges it into the default Ubuntu overlay so the file can be passed
directly to `render.sh --values` (which replaces that overlay). It refuses a receipt
whose repository or source commit differs from the manifest, and prints the
`ctr images import/tag/label` commands for the target node without running them.

Status: `gnb` is the only image whose build inputs were checked against its
builder. `ue` is declared from its recipe; `traffic-manager` is only the Go binary
build, not an image package; the 5GC NFs are listed as pinned, not rebuilt by this
tool. The tool has been tested with stub inputs and fake receipts, not with a real
build, and the printed import commands are unverified on a host.

## Installation

This section is for a Helm-managed release. For a backend-managed reference
city, continue with [native commissioning](../../README.md#commission-the-network-and-start-the-applications).

`scripts/install.sh` runs the five steps below in order from a `render.sh` output
directory (native prerequisites, server-side dry run, `helm upgrade --install`
with every `values-NN.yaml` plus `bootstrap-values.json` last, namespace label,
wait for Ready). It stops at the first failing step; rerunning is safe. It is a
read-only plan unless `--apply` is given, needs root with `--apply`, refuses to
run while host links named by the render are missing, and never bypasses the
post-renderer's deployability gate, so an offline-preview render that is not
deployable fails at the Helm step.

```bash
sudo bash infrastructure/onprem/scripts/install.sh \
  --render-dir /path/to/render --kubeconfig /etc/kubernetes/admin.conf \
  --python "$HOME/.venvs/5gcityverse-onprem/bin/python"          # plan
# add --apply to execute; --context/--node for a non-default cluster or node
```

It has only been checked with `bash -n` and stubbed `kubectl`/`helm`/Python, not
against a cluster. The manual commands it wraps follow.

Before Helm, provision the native API credentials, UPF/RAN evidence source and retained
host directories using the backend virtualenv described in the startup guide:

```bash
sudo "$HOME/.venvs/5gcityverse-onprem/bin/python" -m backend.onprem.operations.deployment.native_runtime --apply
```

The command defaults to `/etc/kubernetes/admin.conf`, its current context, the
local hostname, and private state `/var/lib/cityverse/operator-native`. It does
not create UEs or traffic. Existing private tokens and MongoDB data are retained;
Helm owns the MongoDB PV definition. For another cluster, pass `--kubeconfig`,
`--context` and `--node` explicitly. Keep its generated private
`bootstrap-values.json` as the last Helm values file so the source revision
triggers an evidence-sidecar rollout after source updates.

On this development host, `fs.inotify.max_user_instances=128` exhausted the root user's
watch instances and made the existing kube-proxy fail with `too many open files`.
The commissioned prerequisite is `1024`, retained in
`/etc/sysctl.d/90-5gcityverse-inotify.conf`. Diagnose that exact failure before
changing a different host's limits; a successful Helm install does not prove
the Kubernetes Service IP or Multus networking is working.

Review the diff, then deploy with explicit kubeconfig, context, and namespace:

```bash
sudo kubectl --kubeconfig "$KUBECONFIG" --context "$CONTEXT" -n free5gc-onprem \
  apply --dry-run=server -f /path/to/render/runtime.yaml
sudo helm upgrade --install cityverse /path/to/render/cityverse-onprem-0.2.0.tgz \
  --kubeconfig "$KUBECONFIG" --kube-context "$CONTEXT" -n free5gc-onprem \
  --create-namespace -f /path/to/render/values-01.yaml \
  -f /var/lib/cityverse/operator-native/bootstrap-values.json \
  --post-renderer infrastructure/onprem/scripts/post-render.sh
sudo kubectl --kubeconfig "$KUBECONFIG" --context "$CONTEXT" label namespace free5gc-onprem cityverse.io/platform=kubeadm --overwrite
sudo kubectl --kubeconfig "$KUBECONFIG" --context "$CONTEXT" -n free5gc-onprem \
  wait --for=condition=Ready pod --all --timeout=300s
```

MongoDB's initial package setup and dependent NF/gNB startup can take several minutes.

For multiple `--values` files, pass every generated `values-NN.yaml` to Helm in
the same order. Use the release and namespace from `render-settings.yaml` if
you overrode them. The chart package retains the physical base defaults, so
the generated overlay must also be passed at installation.

Before adopting manually deployed NFs or custom images, review Helm ownership, Pod specs, PVCs, and image differences. This directory cleanup did not redeploy or overwrite live NFs. The backend manages its observer, callback, capture, subscriber provisioning, and UE lifecycle; they are not embedded in this chart.

## Backend boundary

- PFCP: `backend/onprem/operations/diagnostics/pfcp_preflight.py`
- Callback and capture helpers: `backend/onprem/operations/deployment/`
- NF image builds and patches: `backend/onprem/images/`

Legacy KVM, offline recovery and stage inventory, Python renderer, four-gNB cutover tools, and their dedicated tests were removed. Active backend and test references no longer point to `infrastructure/onprem/kubeadm`.

## Script verification and requirements

The scripts use a small handwritten CLI following the Bash skill's `docs/script-patterns.md → Argument Parsing Patterns` guidance.

| Requirement | Implementation |
| --- | --- |
| REQ-001 Pin the upstream source | `render.sh` checks revision and dirty tree |
| REQ-002 Pure IaC | Helm templates and declarative patches in `post-render.sh` |
| REQ-003 No retired host mutation | The legacy `host-network.sh` entry point has been removed |
| REQ-D1 N3 delay declaration | `transport-delay.yaml` computes budgets; runtime actuator is unavailable |
| REQ-D2/D3 No legacy delay mutation | Both legacy delay entry points have been removed |

Verification used `bash -n`, system ShellCheck, and an actual Helm render.

## Virtual-site inventory and N3 effects

### Virtual-site inventory and admission preflight

The example declares eight virtual compute sites and seven cells, independently
of bootstrap deployments, in one `free5gc-onprem` namespace on one Kubernetes node. The selected gNB Pod carries
`cityverse.io/cell-id`; compute workloads carry `cityverse.io/compute-site-id`.
These labels identify simulated locations and do not create node, CPU, or failure
isolation. The `colocated` node selector and all fixed-address workload replica
counts remain unchanged.

`render.sh` exports `virtual-sites.json`, `n3-delay.json`, and
`virtual-sites-validation.json` beside `runtime.yaml`. The first two artifacts
have a shared topology revision and checked content digests. The validation
report calculates baseline occupancy from every rendered Pod container,
including evidence sidecars. No N6 traffic sidecar is bootstrapped. It fails the render when a fixed
workload exceeds its site's budget or rendered non-RAN requests plus system,
RAN, and UE reserves exceed the host envelope (unless the operator explicitly
allows host overcommit). Site budgets are logical ceilings, not reserved host
shares; empty-site budgets consume no host capacity. Rendered RAN requests must
fit the RAN reserve and are not added a second time. System and UE reserves must
cover only workloads outside the rendered inventory. The report exposes
`hostBaselineWithReserves`, `reserveAccounting`, and
`siteBudgetsReserveHostCapacity: false`; `totalBudget` is only the sum of logical
caps, not host allocation. This static render check is not the concurrent runtime
reservation ledger. The default logical caps total 6500m CPU and 6528 MiB memory;
the configured host envelope is 16000m and 14848 MiB.
`relativeCapacity` remains a planning weight. Budgets are published for backend
admission; Kubernetes does not enforce per-site quotas in this shared namespace.

The documented Helm install/upgrade command uses `scripts/post-render.sh`, which
now runs this accounting gate against the complete normalized dependency output
before emitting any manifest to Helm. A changed upstream resource request is
therefore checked on install/upgrade too, not only during `render.sh`. Omitting
the required post-renderer is an unsupported direct Helm workflow, not a checked
deployment path; this local gate does not replace cluster admission policies.

Accounting currently supports one-replica Deployments and StatefulSets only.
Other workload/scaling/operator resource kinds (including standalone Pods,
DaemonSets, Jobs and HPAs) are rejected, not silently omitted. Restartable init
containers, Pod-level resources and runtime classes with admission-time overhead
are explicitly unsupported and rejected pending an accounting extension.
Ordinary init-container peaks and explicitly declared Pod overhead are included;
limits supply missing request dimensions conservatively. This remains a static
pre-admission check: cluster-injected resources must be reconciled from actual
observations before runtime capacity decisions.

Validation requires one Central, at least one declared gNB, a selected gNB
reference, valid service/network references and one replica per bootstrap NF.
There is no fixed gNB/distributed/service count. Multiple service DNNs sharing
one S-NSSAI are grouped in SMF configuration. This is compilation, not evidence
that all services have connected through the shared UPF. Chart coordinates are
now authoritative metres. Legacy backend inventory/API/spatial adapters still
expect kilometres or v1 and need explicit migration; no implicit conversion or
fallback is provided by the compiler.
The old host-network creator, N3 mutation/reconciler, and native resource
commissioning entry points have been removed. Legacy cleanup remains scoped
to the exact resources of a separately authorized old release.

Before deployment, compare the authored envelope with the actual target node:

```bash
kubectl --kubeconfig "$KUBECONFIG" --context "$CONTEXT" get node kiiwindows -o json > node.json
python3 infrastructure/onprem/scripts/validate-virtual-sites.py \
  /path/to/render/runtime.yaml --node-json node.json
```

The command checks allocatable capacity. It does not account for unrelated
live workloads; review the node's allocated requests as part of commissioning.
Dynamic UE admission, UPF creation, reservation, and SMF routing remain backend
work. An Edge budget does not cause a Pod to move to a different physical node.

### N3 declaration versus runtime effect

The N3 `delayUs` values describe the links. Rendering the ConfigMap alone does not apply netem.

The optional runtime-profile field `latencyModel {enabled,
aMsPerMetre?, bMsPerMetre?, tierMs?, jitterRatio?, accessLossPerKm?}` is compiled
to `city.transportDelay.latencyModel` and declared in `n3-delay.json`. The backend
then shapes access (UE `ueTun0`, gNB `eth0`), backhaul (gNB `n3`, UPF `n3`) and UPF
tier (UPF `n3`, `n6`) segments with tc netem inside the Pods so that
`RTT = 2 * (access m * a + backhaul m * b + tier ms)`; defaults and validation live
in `backend/onprem/runtime/ue/latency_model.py` (see the [UE runtime guide](../../backend/onprem/runtime/UE_RUNTIME.md)). When the field is
absent or `enabled` is false, activation only clears previously recorded rules.

Historical receipts describe their original revision.
