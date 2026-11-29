# Metre migration shape — non-live example

This explicitly selected example uses the approved first-city geometry:
24,000 × 24,000 m and central (12,000, 12,000) m, with the approved 2300m cap.
It is **count=0 infrastructure-only**, not the user's final UE roster and not
proof of all-UE registration. Nothing selects this file automatically.

`city.json` is the single entrypoint; versioned reusable profile files carry
capacities, core/service declarations, adapter transport and application policy.
No inline credentials are present. The identity roster is empty deliberately;
do not use generated or guessed SUPIs/credentials for the actual migration.

The explicit directional N3 delays preserve the preceding chart's declarations
(selected gNB: 4.748 ms each way); moving central has **not** recalculated delay.
Other facilities remain declarations only. These delays are not measured QoS.
All counts, facility coordinates and bounds are input, not compiler constants.

From repo root in Ubuntu with an explicitly configured project Python:

```bash
CITYVERSE_PYTHON=/absolute/path/to/project-venv/bin/python \
  bash infrastructure/onprem/scripts/render.sh \
  --city infrastructure/onprem/examples/metre-city/city.json \
  --hostname example-node --output /new/output/directory
```

The runtime profile selects the digest-pinned gNB/UE registration pair in
deferred PDU mode with a 30-second gNB completion timeout. The empty UE roster
needs no subscriber profile or credentials.

To exercise the install post-renderer offline, set
`CITYVERSE_GNB_ARTIFACT_DIR` to the matching registration build directory
containing the OCI archive, build receipt, source and test evidence from
`scripts/build-images.py build ue`. Export the same `CITYVERSE_PYTHON` used
for the render and set
`CITYVERSE_CITY_INPUTS_FILE` to the [city input-path manifest](../../city_compiler/reference/INPUTS.md)
using this `city.json` and the same operational overlay as the render. For the
command above, the overlay is `../../value.yaml` with
`CITYVERSE_LOCAL_HOSTNAME` replaced by `example-node`.

```bash
env -u CITYVERSE_OFFLINE_PREVIEW helm template cityverse \
  /new/output/directory/cityverse-onprem-0.2.0.tgz -n free5gc-onprem \
  -f /new/output/directory/values-01.yaml \
  --post-renderer infrastructure/onprem/scripts/post-render.sh
```

Helm exits successfully after admission. To see the verifier's JSON status
(`offline_pair_capability_verified`), run the same gate on the rendered
workloads:

```bash
python3 infrastructure/onprem/scripts/validate-virtual-sites.py \
  /new/output/directory/runtime.yaml --require-deployable
```

These commands do not contact Kubernetes or exercise UE registration.
