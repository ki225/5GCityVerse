# City input configuration

`CITYVERSE_CITY_INPUTS_FILE` optionally selects one JSON/YAML path manifest for
the compiler and post-render configuration comparison. It is configuration,
not a credential or an operator approval. No source-code inventory, approved
file checksum, expiry, or expected revision is accepted.

```json
{
  "schemaVersion": "cityverse.city-inputs/v1",
  "cityInput": "/absolute/path/city.json",
  "baseValues": "/repo/infrastructure/onprem/values.yaml",
  "upfProfile": "/repo/infrastructure/onprem/profiles/shared-upf.yaml",
  "overlays": ["/absolute/path/operational-values.json"]
}
```

All five fields are required. Paths must resolve to regular absolute files.
Overlays are applied in the stated order and cannot override the city's model,
bootstrap definition, or generated compiled contract. The compiler still checks
the city/profile schemas, geometry, native operation profile, capacity and
rendered configuration. Content digests remain identifiers, not approvals.

`recompile(path)` returns `(compiled_values, manifest)`; `from_environment()`
loads the selected input manifest. The standalone CLI also accepts explicit
`--city`, `--base-values`, `--upf-profile`, and ordered `--values` arguments.

Deployment post-render validation requires this manifest to compare the actual
render with the selected source configuration. It does not require a human to
approve a hash. Local preview can omit it, but preview is not live acceptance.

Old city-authority manifests must be replaced with this five-field document.
`files`, `compilerFiles`, `expectedConfigRevision`, and the old authority
environment variables are not supported. No live documents are migrated by the
compiler itself.

The local runtime observation configuration likewise contains no manually
approved crictl/kubelet executable hash, host-policy hash, or configuration
hash. `kubeletConfig`, when used, contains only `path`. The observer still
checks the current PID namespace, boot/process identity, actual runtime socket,
node binding, file permissions and before/after observation consistency. Its
calculated evidence identifiers do not authorize execution.
