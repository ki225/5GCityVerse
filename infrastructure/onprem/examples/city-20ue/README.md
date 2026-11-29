# 20-UE / 4-gNB on-prem city

A count=20 city with a populated roster and the commission/operator templates
the native backend needs. Every JSON file at this level and in `commission/` is
produced by [`generate.py`](generate.py); `operator/` holds hand-maintained host
templates.

| File | Content | Consumed by |
|---|---|---|
| `city.json`, `profiles.json`, `runtime.json` | 24 km × 24 km, one Central, two Distributed, four Edge and four gNBs on a 6 km ring. The 20 residents each have four authorized services and a 50m CPU / 64 MiB request. The Central baseline contains AMF, AUSF, UDM, UDR, NRF, SMF, PCF, NSSF, one shared UPF, MongoDB and WebUI. | `city_compiler`, `compile_commission` |
| `ue-positions.json` | Scenario participant positions for the 20 UEs, five per gNB, with their expected nearest gNB | Scenario demand input |
| `commission/identity-mapping.json` | Roster: `ue-001..020` → `imsi-208930100000001..020`, credential group 0, access service `embb` | `compile_commission`, subscriber provisioning `--identity-mapping` |
| `commission/registration-profile.json` | Registration-only UE/gNB image pin and per-SUPI authorization of the four slices. The Helm runtime uses the same registration profile. | `compile_commission` |
| `commission/credential-groups.json` | `groups.json` for the UE credential Secret: four groups, each the free5GC public test K/OPc | `native_runtime --ue-credentials-source`, subscriber provisioning |
| `commission/commission-template.json` | Commission template (relative paths, `REPLACE_WITH_KUBE_CONTEXT`) | `generate.py materialize` |
| `operator/*.example.json` | Intent configuration, city infrastructure policy, AF policy journal inventory | `scripts/setup.sh --start --native` (see [launcher README](../../../../docs/onprem-launchers.md#native-backend)) |

Public free5GC test identity values: PLMN 208/93, K `8baf473f2f8fd09487cccbd7097c6862`,
OPc `8e27b6af0e692e750f32667a3b14605d`, AMF `8000`. They are published test
values, not secrets. S-NSSAIs follow `operator-services`: embb 1/000001,
urllc 2/000002, mmtc 3/000004, v2x 4/000005, DNN `internet`.

## Generate, check, materialize

From the repository root with the backend Python (`PYTHONPATH=.`):

```bash
python infrastructure/onprem/examples/city-20ue/generate.py check            # files == generator output
python infrastructure/onprem/examples/city-20ue/generate.py write --ues 40 --gnbs 4 --output /tmp/city-40ue
python infrastructure/onprem/examples/city-20ue/generate.py materialize --context <kube-context> --values /secure/operational-values.yaml --output /secure/city-20ue
```

`materialize` writes `city-inputs.json` (`cityverse.city-inputs/v1`) and
`commission-template.json` with absolute paths, which `native_runtime
--stage-sources` and `CITYVERSE_CITY_INPUTS_FILE` require. It never overwrites.
`write` accepts 1–1000 UEs and 1–12 gNBs. When the selected `--values` contain
`images.gnb`, `materialize` writes local city, runtime and registration profiles
that pin that digest for both sides of the deferred registration pair. The
post-renderer checks the image against the artifact directory.

## Deploy the reference city

Follow the [official on-prem flow](../../../../README.md#on-prem-deployment) from the repository root. It builds or selects the registration pair and managed SMF, materializes this example, renders the chart, and runs `commission_city` on the selected node. The command binds [deployment sources](operator/deployment-sources/README.md) to that render and records the live identities of retained objects. The native backend creates the initial workloads. The same walkthrough covers subscriber provisioning, the browser flow and ownership-checked teardown.

## Known limits

- **IMSI range.** SUPIs start at the native credential adapter base
  `BASE_IMSI = 208930100000001` (`backend/onprem/core/settings.py`). The free5GC
  WebConsole default range `imsi-208930000000001..` is rejected by
  `compile_commission` ("Native credential adapter cannot represent the
  explicit identity"); the same 1000-slot base is assumed in `free_ran.py`,
  `residents.py`, `ue_population.py`, `runtime/policy/absence.py` and `runtime/sources/oam.py`.
- **Four gNBs, UEs by position.** `runtime.json` adds `gnb-2`, `gnb-3` and `gnb-4`
  to the selected `gnb-1` (workload `gnb-embb`). Each has its own N2 and N3
  address ending in .31 through .34. `bootstrap.accessMode` is `nearest-deployed-gnb` and each
  roster identity carries `bootstrapPosition` (the same position as `ue-positions.json`),
  so bootstrap registration builds each UE Pod with `GNB_HOST` = its nearest deployed gNB:
  five on each gNB. Moving a registered UE to another gNB is
  `backend/onprem/runtime/ue/reattach_operation.py` (deregister + register + PDU session; brief outage,
  not a handover). Verified only through the compiler, Helm template rendering and the
  registration manifest builder, not on a cluster.
- **Deployment-sources templates.** [`operator/deployment-sources/`](operator/deployment-sources/README.md)
  holds one `*.example.json` per document the `--deployment-sources-template` input
  references (root, observation sources and their parts, host admission policy,
  artifact policy, deployment plan, runtime absence, bootstrap subscriptions). Field
  sets are validated by the backend readers. The compiled city includes a
  deferred `bootstrap.nativePair` and requests-based admission. Set
  `CITYVERSE_GNB_ARTIFACT_DIR` to the matching registration/NSSAI build directory.
  The formal commissioning command stages sources on the target node and reads its kubelet configuration.
- **Host-specific inputs.** The reference files describe the operator inputs. Commissioning generates the installed files with this deployment's origins, identities, digests and paths. Use the emitted `environment.json` and `operator.env` to launch the native backend.
- For the host, software versions and verification results of the reference deployment, see the [root README](../../../../README.md#on-prem-deployment).
