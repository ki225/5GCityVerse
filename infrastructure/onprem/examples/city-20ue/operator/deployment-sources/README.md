# Deployment sources for the 20-UE city

For a fresh installation use the [project README](../../../../../../README.md#on-prem-deployment).
`python -m backend.onprem.operations.deployment.commission_city` generates the full-phase
deployment and observation sources from the commissioned city, a deployable chart
render and the selected Kubernetes node. It records the UID of each retained
prerequisite. Every rendered workload goes into the backend create set. The
generated population covers the 20 resident bindings and all four serving gNBs.
The output is private to the operator because it includes the subscriber inputs.

The installer also exports `CITYVERSE_DEMAND_CATALOG_FILE` in `operator.env`.
Its system catalog binds the city's slice and DNN mappings to the commissioned
iperf3 profile. The scenario layout supplies the configured starting coordinates
for all 20 residents. The eMBB workload sends 1.2 Mbps uplink UDP. Its basic
and high quality targets require mean receiver rates of 1.0 and 1.1 Mbps,
respectively, over 5 seconds. The other three services have no commissioned
traffic producer. The frontend obtains these definitions from the demand catalog.

If the UI displays catalog version `managed-iperf3-receiver-v1`, run
`python -m backend.onprem.operations.deployment.commission_catalog --state-dir "$STATE"`
from the repository using the commissioning Python environment. The upgrade
checks the original catalog against the commissioned city, saves its v1 copy,
and publishes v2 at the same path. Reload the page and save a new draft under
v2 to select the comparable receiver targets. Previously saved drafts keep their
original catalog revision.

The files below describe the host-specific contract for manual staging and
inspection. The fresh installer generates its own files directly.

`python -m backend.onprem.operations.deployment.native_runtime --stage-sources` needs
a `cityverse.deployment-sources/v2` document plus the documents it references. This
directory holds one `*.example.json` per document, with the field sets taken from the
validators in the code. Values that you must supply start with `REPLACE_`. Copy the files
to a private directory on the Kubernetes node, drop the `.example` suffix, and fill them in.

See [verification](#what-has-been-checked) for the four-gNB profile.

## Files and where they are validated

| File | `schemaVersion` / shape | Referenced from | Validator |
|---|---|---|---|
| `deployment-sources.example.json` | `cityverse.deployment-sources/v2` | `--deployment-sources-template` | `DeploymentSourcesConfiguration.read` (`backend/onprem/runtime/sources/bootstrap_configuration.py`) |
| `observation-sources.example.json` | `cityverse.observation-sources/v2` | root `observationSources` | `ObservationSourcesConfiguration.read` (same file) |
| `inventory.example.json` | exact keys, no schema field | observation `inventory` | `compose_pinned_observation_sources` (`backend/onprem/orchestration/composition/observation_sources.py`) |
| `accounting-policy.example.json` | `cityverse.native-accounting/v2` | inventory `accountingPolicy` | `backend/onprem/intents/application/allocation_admission.py` |
| `admission-profile.example.json` | profile ref, version and digest | inventory `admissionProfile` | commissioned profile catalog |
| `../city-infrastructure-policy.example.json` (existing) | `cityverse.infrastructure-policy/v2` | inventory `policy` | `InfrastructurePolicy.from_dict` |
| `population.example.json` | exact keys | observation `population` | `compose_pinned_observation_sources`, `RegistrationEvidenceConfig` |
| `sessions.example.json` | exact keys | observation `sessions` | `compose_pinned_observation_sources` |
| `applications.example.json` | exact keys | observation `applications` | `compose_pinned_observation_sources` |
| `pending-sources.example.json` | exact six keys | observation `pendingSources` | `configured_observation_journals` (`observation_journals.py`), `prepare_journals` (`journal_preparation.py`) |
| `application-controller.example.json` | `schema: cityverse.application-controller/v1` | pending `application-journal.controllerConfig` | `configured_application_controller_config` (`backend/onprem/orchestration/managed_rounds/intent_setup.py`) |
| `upf-controller.example.json` | `schema: cityverse.upf-controller/v1` | pending `upf-journal.controllerConfig` | `configured_resource_controller_adapter` (`resource_providers.py`) |
| `host-admission-policy.example.json` | `cityverse.host-admission/v2` | root `hostAdmissionPolicy` | `HostAdmissionGate._policy`, `preparation_host_policy` (`backend/onprem/storage/core/host_admission.py`) |
| `artifact-policy.example.json` | `cityverse.deployment-artifacts/v1` | root `artifactPolicy` | `deployment_artifact_policy` (`bootstrap_deployment_plan.py`), `normalize_artifact_policy` (`source_staging.py`) |
| `deployment-plan.example.json` | `cityverse.bootstrap-deployment-plan/v1` | root `deploymentPlan` | `deployment_plan` (`bootstrap_deployment_plan.py`) |
| `runtime-absence.example.json` | `cityverse.local-runtime-absence/v2` | root `runtimeAbsence` (optional) | `LocalRuntimeAbsenceSource._policy` (`backend/onprem/runtime/resources/city_inventory.py`) |
| `bootstrap-subscriptions.example.json` | `cityverse.bootstrap-subscriptions/v2` | root `bootstrapSubscriptions` (optional) | `NativeBootstrapSubscriberReader.configuration` (`backend/onprem/operations/provisioning/subscribers.py`) |

Every `{"path": ...}` reference must point to an absolute, regular, non-symlink file whose
resolved path equals the written path (`observation_file`). The size limit is 16 MiB.
`sha256` is not accepted next to `path` in the documents the runtime reads. The template
may contain it; see the staging section below.

## Fill order

1. Run `generate.py materialize --context <ctx> --output <dir>` to get `city-inputs.json`
   and `commission-template.json`. The commission digest, `configRevision` and `configDigest`
   come from compiling these inputs.
2. Choose a private state directory (`REPLACE_WITH_ABSOLUTE_STATE_DIR`). Fill in
   `host-admission-policy`, `pending-sources`, both controller configs and `applications`
   so that all their journal paths agree (constraints below).
3. Read the cluster for UIDs, Pod/container identities and images. These go into
   `city-infrastructure-policy`, `population`, `sessions`, `bootstrap-subscriptions` and
   `runtime-absence`.
4. Write `deployment-plan`: list every rendered object exactly once, under either
   `creates` or `retained`.
5. Pin the selected registration-pair image and build directory in `artifact-policy`.
   The example uses `nativePair` for both gNB and UE. Write the root, then run
   `--stage-sources`.

## Scope fields (stage rewrites them)

`commissionDigest`, `cityId`, `configRevision`, `configDigest`, `context` and `namespace`
must equal the commission (`... commission scope differs`). During `--stage-sources`, the
staging step overwrites these keys with the compiled commission's values wherever they
occur in a referenced JSON document. That includes the controller configs,
`population.configuration` and the accounting policy. In a template, you can therefore
leave these six fields as placeholders. In files you activate directly, they must be exact.

## Field reference

`R` = required, `O` = optional. Source: **derived** means it comes from commission, compile or
render output. **host** means only the operator or node can supply it.

### Root `cityverse.deployment-sources/v2`
Unknown or missing required keys are rejected with `Exact deployment source configuration required`.

| Field | R/O | Constraint | Source |
|---|---|---|---|
| `schemaVersion` | R | literal | - |
| scope fields (6) | R | equal to the commission | derived (rewritten by stage) |
| `observationSources`, `hostAdmissionPolicy`, `artifactPolicy`, `deploymentPlan` | R | `{path}` | host file paths |
| `infrastructureResourceTimeoutMilliseconds` | R | `int > 0` | operator |
| `observationOperationTimeoutMilliseconds` | O | `int > 0` | operator |
| `bootstrapPhase` | O | `full` (default) or `core-infrastructure` | operator |
| `runtimeAbsence`, `bootstrapSubscriptions`, `residentReplacement` | O | `{path}` | host |
| `bootstrapContinuation` | O | `{path}` | written by `--stage-continuation`; stage drops it from the template |

`residentReplacement` is not included as an example. It is `{ueId, image, artifactDirectory}`.
It is used only for a resident replacement, and `deployment_artifact_policy` checks it.

### `cityverse.observation-sources/v2`
These keys are exact: the scope fields plus `inventory`, `population`, `sessions`,
`applications` and `pendingSources`. Each domain is a `{path}` reference or `null`
(not configured). A formal city scenario needs all five to be non-null (`bootstrap.py`).
`deployment_plan` needs `inventory`.

- **inventory**: exact keys `policy`, `renderedManifest`, `accountingPolicy`,
  `admissionProfile` (`null` or `{path}` to `{ref, version, digest}`), and
  `dynamicAuthority` (`null` or `{path}` to a `cityverse.dynamic-nf-observation/v1` document,
  see `infrastructure/onprem/city_compiler/admission.py`). `renderedManifest` must equal the
  plan's `renderedManifest`. Stage rewrites both to the new render.
- **accounting policy**: these keys are exact. `configRevision` equals the city's revision.
  `hostRef` is the city `deployment.hostRef`. `backingId` and `backingUid` match a
  `backing` entry in the infrastructure policy. `resourceBasis` is `requests`. `overcommit`
  is `forbidden`. `requiredJournalSources` is the six capacity sources, or only
  `["city-allocations"]` when no journal receipts are passed. `admissionProfile` is
  `{ref, version, kind: "admission", data}` and must equal a commissioned `admission` profile.
- **population**: requires `configuration` and `bindings`. Optional keys are `sourceTargets`
  and `bindingMode` (`commissioned-deployment-owners/v1` only). `configuration` is a
  `RegistrationEvidenceConfig` (`backend/onprem/domain/evidence/registration.py`):
  images are `name@sha256:<64 hex>`, `gnb_id` is 6 hex digits, `plmn` is 5–6 digits, SMF
  `process_executable` is `null`, and AMF and gNB use absolute executables. In dynamic mode,
  every `pod_name` is `null` and `sourceTargets` maps each `logical_id` to the commissioned
  component name. In static mode, all `pod_name` values are set and `bindingMode` is omitted.
  `bindings` has one `{ueId, podName}` entry for each resident, which is 20 for this city.
  The example lists the 20 first-generation resident Pod names. The
  `additional_gnbs` field binds the three additional registration sources.
- **sessions**: exact keys `smfOrigin`, `requestTimeoutSeconds`, `networkScope`, `targets`
  and `instanceIds`. It also has either `maximumAgeSeconds` or
  `mode: "current-native-session-cut/v1"`, and optionally `candidateObservation` and
  `bindingMode`. Each `targets` entry is exact:
  `{pod_name, pod_uid, native_upf_id, container, n6_interface}`. `instanceIds` has the keys
  `smf`, `upf` and `gnb`, and its values are infrastructure-policy `resource_id`s. A UPF
  instance must be a `kind: "upf"` target there. Dynamic `bindingMode` also needs
  `candidateObservation`. The fresh installer keys its targets by native UPF workload name
  and maps each name to a commissioned infrastructure resource ID. For a four-gNB city,
  each UPF has three `additionalGnbPaths` alongside the primary path. Each entry binds its
  own `gnbId`, `gnbPodName`, `gnbContainer`, `gnbN3Interface` and `n3Peer`.
  A source describing just the primary path provides reachability evidence for that path.
- **applications**: exact keys `applicationJournal`, `routeJournal`,
  `requestTimeoutSeconds`, `maximumAgeSeconds`, `templates`, `slots`, `profileBindings`
  and `managerImage`. `templates` and `slots` must equal the application controller config.
  `profileBindings` has the same keys as `slots`, and each value is `{ref, version, digest}`.
  Commission generates one slot per resident UE, named `central-traffic-0` ... `central-traffic-{N-1}`
  (N = commission UE count, `application_catalog` in `commission_sources.py`). Each slot has unique
  Pod, Service and endpoint names and serves at most one live iperf3 instance; the 20-UE example lists 20.
- **pendingSources**: exactly six keys. The values for `city-allocations`,
  `intent-journal`, `resident-population` and `runtime-generations` are path strings
  or `null`. The values for `application-journal` and `upf-journal` are
  `{controllerConfig: {path}, targetSites: {target: siteId}}` or `null`. `targetSites` keys
  cover the controller's full target set: app slots, or UPF template Pod names plus
  `existing_targets`. Site ids must be `central`, `distributed` or `edge` facilities.

### Journal path constraints (host)
`--prepare-journals` enforces these constraints:
- host `journalPaths` must equal `pendingSources` with the controllers' `journal` paths
- `city-allocations` must equal `intent-journal`, and its file name must be
  `intents.sqlite3`
- `resident-population` must be `<runtime-generations stem>.population.db` in the same
  directory
- `auxiliaryJournalPaths.service-routes` must equal the application controller
  `binding_registry` and `applications.routeJournal`
- all six writer databases must be distinct files
- `lockPath` must not alias any journal

### `cityverse.host-admission/v2`
The required keys are `schemaVersion`, `mode` (`bootstrap-exclusive`), `commissionDigest`,
`context`, `namespace`, `lockPath` and `journalPaths` (exactly the six capacity sources).
`auxiliaryJournalPaths` is optional. If present, it has only `service-routes`.

At runtime, each journal needs a `<journal>.host-admission.json` marker that contains
exactly `{"path": "<this policy file>"}`. The lock file must hold at least one byte. On
POSIX, files must be owned by the current user with mode `0600`.

### `cityverse.deployment-artifacts/v1`
The required keys are `schemaVersion`, `commissionDigest` and `nativePair`
(`{image, artifactDirectory}`). `ueArtifact` is optional and has the same shape.
- `nativePair.image` must equal the compiled `bootstrap.nativePair.image`, and a rendered
  container must use it.
- The UE image (`ueArtifact`, or `nativePair` when there is no `ueArtifact`) must equal the
  registration profile image.
- Directories must be absolute, existing, and not symlinks.

### `cityverse.bootstrap-deployment-plan/v1`
The required keys are `schemaVersion`, `commissionDigest`, `renderedManifest`, `creates`
and `retained`. The optional keys are `retainedDependencies` and
`retainedExternalDependencies`.
- `creates[]` = `{kind, name, siteId, bootstrapTarget, bootstrapKind}`. `kind` is one of
  `Pod`, `Deployment`, `StatefulSet`, `ConfigMap`, `Service`, `Secret`,
  `PersistentVolumeClaim`, `ServiceAccount`, `Role`, `RoleBinding`,
  `NetworkAttachmentDefinition`, `PodDisruptionBudget` or `NetworkPolicy`.
- A workload's `siteId` and `bootstrapTarget` must match the render. A host gNB uses
  `siteId: null`.
- Non-workload creates must come before the workload of the same
  `bootstrapKind:bootstrapTarget`.
- `retained[]` = `{kind, name, observedObject: {path}}`. `observedObject` is the live object
  JSON with `uid`, `resourceVersion`, `labels`, `annotations` and `ownerReferences`.
- `retainedDependencies[]` = `{kind: PersistentVolumeClaim, name, workloadName,
  claimTemplate, ordinal, observedObject}`. `name` is `<claimTemplate>-<workloadName>-<ordinal>`.
  The PVC must be `Bound` to a retained PV.
- `retainedExternalDependencies[]` = `{kind, name, observedObject}`. It must cover exactly
  the ConfigMaps and ServiceAccounts referenced by rendered workloads but not rendered
  themselves, and each needs `ownerReferences: []`.
- `creates` and `retained` together must cover every rendered `(kind, name)` exactly once.
  The example reproduces the rendered four-gNB installation's 15 workload creates,
  59 retained chart objects, three external prerequisites and one derived MongoDB claim.
  The `observedObject` paths must resolve to actual API readbacks on the target.
  The installer regenerates the partition if the chart changes.

### `cityverse.local-runtime-absence/v2`
All keys in the example are required, and `kubeletConfig` (`{path}`) is optional.
- All other values are non-empty strings, except `kubeletPid` and `kubeletStartTicks`,
  which are integers greater than 0. These two are checked as metadata only; the live
  kubelet is found again at runtime.
- `writerScope` is `enrolled-kubernetes-only`.
- `hostAdmissionPolicyPath` equals the host policy path. Stage rewrites it.
- `runtimeEndpoint` is `unix:///...`.
- `kubeletConfig.path` must be the live kubelet `--config` file. Stage reads it and leaves
  it in place.

### `cityverse.bootstrap-subscriptions/v2`
The keys in the example are exact. With `bindingMode: commissioned-deployment-owners/v1`,
remove `podName`, `podUid` and `containerId`, and add `bindingMode` and `bootstrapTarget`.
`image` is pinned by digest. `database` matches `[A-Za-z0-9_-]+`. `credentialsFile` points to
a list of four `{key, opc}` entries with 32 hex characters each (for example,
`../../commission/credential-groups.json`). Stage copies this file into the output directory.

## What `--stage-sources` does with the template

From `stage_source_configuration` in `backend/onprem/operations/deployment/source_staging.py`:

1. The template is read through `historical()`. Its own path and the commission template
   path must be absolute.
2. `bootstrapContinuation` is dropped. Then the tree is imported recursively:
   - Every reference shaped as `{path}` or `{path, sha256}` is read. If `sha256` is present,
     the bytes must match (`Historical input bytes differ`). The output reference is always
     path-only.
   - A JSON file is imported recursively and written as `import-N.json`. A non-JSON file is
     copied byte for byte. The same path is imported once.
   - Kubernetes objects (any dict with `apiVersion` and `kind`) are copied verbatim.
   - The keys `validFrom`, `validUntil`, `authorizedImages`, `crictlSha256`,
     `kubeletExecutableSha256` and `hostAdmissionPolicySha256` are dropped.
   - The six scope fields are overwritten.
   - `cityverse.host-admission/v1` becomes `/v2`.
   - The artifact policy is normalized: `receiptSha256` and `testsSha256` are dropped.
   - Every `renderedManifest` (and `observationMapping`) is replaced by the new render.
   - Plain strings, such as journal paths, `lockPath` and `kubeletConfig`, are kept as they
     are.
3. Every referenced file in the template tree must therefore exist when staging runs. That
   includes the old `renderedManifest` and the `kubeletConfig` file, even though they get
   replaced or are only checked.
4. `runtimeAbsence.hostAdmissionPolicyPath` is set to the new host-policy copy.
   `deploymentPlan` gets the new `renderedManifest` and `commissionDigest`. The plan's
   `creates` and `retained` names must equal the new render's object set, or staging fails
   with `Current render changes deployment object set`.
5. The result is checked only by `DeploymentSourcesConfiguration.read` and
   `deployment_plan`. The artifact, host, runtime-absence and subscription documents are
   checked later, by the commands that use them.
6. The output directory also contains `environment.json`, with the seven
   `CITYVERSE_*` paths for `native_env.py --native-environment`.

The host policy is copied to a new path, but the existing journal markers still name the
old one. `HostAdmissionGate` therefore rejects the staged policy
(`Host admission writer enrollment differs`) until `--prepare-journals --apply` moves the
enrollment to the new policy (`migrate_journal_enrollment`). On a first install, the same
command creates the journals and markers.

```bash
python -m backend.onprem.operations.deployment.native_runtime --stage-sources \
  --current-city-inputs /secure/city-20ue/city-inputs.json \
  --commission-template /secure/city-20ue/commission-template.json \
  --deployment-sources-template /secure/sources/deployment-sources.json \
  --chart-directory "${RENDER_DIR:?set RENDER_DIR to the matching render output}/cityverse-onprem-0.2.0.tgz" \
  --output-directory /secure/staged-$(date +%s)
```

## What has been checked

The fresh installer ran on Ubuntu WSL with Kubernetes. It recorded the actual
namespace, cluster and node identities, five host links, a Bound volume claim
and enrolled writer journals. The roster contained 20 rows at revision 1.

In a separate read-back, all 19 operator examples were parsed and their host
placeholders filled in a private scratch directory. The backend deployment
plan and artifact readers verified the exact rendered object set and selected
images. The infrastructure policy and admission profile covered 15 workloads
on seven logical compute sites. The registration configuration covered 20
bindings and four gNB source identities. The session configuration included
one N3 probe per gNB. The controller catalog, subscription configuration,
runtime-absence policy, host policy, journal inventory and intent validators
accepted the filled documents. The default AI budget allows `update_qos`.
The UPF controller has empty create and resize catalogs. Runtime evidence for
scenario execution is reported separately in the project README.

For manual staging, include operational values when materializing the city
inputs. Passing the packaged chart supplies the Helm dependency. The input
manifest supplies the ordered values overlays. Keep the full-phase setting,
the commissioned admission profile, every resident binding and the UPF
observation target together when changing the city.
