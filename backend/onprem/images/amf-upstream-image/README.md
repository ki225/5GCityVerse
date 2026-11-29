# Pinned upstream AMF image

Builds official `free5gc/amf` commit
`d2020abc0a0853907ffe635ae4d1749400f07b0f` (upstream main snapshot), which
contains PR #242's NRF heartbeat / stable instance-ID fix. This is a project
snapshot image, **not an official free5GC release**.

The existing `amf-stale-context-map.patch` is retained (SHA-256
`34ccdeebf197727bd7246de084836a8cf149c088ae950e13f94598c718cc45e4`).
Production source
retains the SUPI-owner `CompareAndDelete` fix and adds the pinned
`amf-membership-v1.patch`, followed by `amf-oam-empty-array.patch`. The last patch
includes the behavior proposed in [AMF PR #323](https://github.com/free5gc/amf/pull/323)
and a local regression test for the registered UE list. Test enum names are
adapted to upstream OpenAPI names.

`GET /namf-oam/v1/ue-membership` is a read-only complete membership census,
not a registered-only list. It includes anonymous contexts allocated before
SUPI publication and nonregistered contexts. Identity publication, membership
replacement/removal and census use the same lock; snapshot does not acquire UE
protocol locks or claim atomic mutable registration/session state. Missing or
malformed identities and uninstrumented pool writers produce incomplete evidence.
The envelope uses `cityverse.amf-membership/v1`, `atomic-membership`, UUID boot
epoch, monotonic revision, UTC observation time, commissioned access/PLMN scope,
sorted unique canonical SUPIs, member/context counts, and in-flight count.
Consumers must bracket independent positive OAM reads with an unchanged census;
an empty registered-only OAM response alone is never absence evidence.

## Build on Ubuntu

Requires Git, Python 3, Docker Buildx with the `default` builder, and the existing
local runtime image `cityverse/amf:02675d94-cas-34ccdeeb` with Docker image ID
`sha256:bde181663d8226ca3a97445b6a03ce28da946b929da45242ce299c81386f0cce`.
This local base has no registry RepoDigest; the build refuses a different ID.

```bash
git clone https://github.com/free5gc/amf.git /tmp/cityverse-amf-source
python3 backend/onprem/images/amf-upstream-image/prepare.py \
  --source-repo /tmp/cityverse-amf-source \
  --output /tmp/cityverse-amf-context
python3 backend/onprem/images/amf-upstream-image/build.py \
  --context /tmp/cityverse-amf-context
```

The output directory must not already exist. The recipe archives the exact
commit, verifies PR #242 ancestry and all three patch checksums, and excludes Git
history and operator configuration from the context. Go 1.26.2 and Go module
versions are pinned; `go mod verify` checks downloaded modules.
For a slow connection, `prepare.py --module-cache /path/to/go/pkg/mod/cache/download`
can seed only the exact public dependency versions listed in upstream `go.mod`.
The prepared source, recipe and optional cache files are hashed and checked by
`build.py` before building.

Output tag: `cityverse/amf:d2020abc-cas-membership-v1-oam-array`.
`build-receipt.json` records its Docker image ID separately from RepoDigests.
The image embeds source provenance, Go build information and a module inventory
under `/usr/share/cityverse-amf/`.

To produce a portable OCI layout without a registry push:

```bash
python3 backend/onprem/images/amf-upstream-image/export_oci.py \
  --image cityverse/amf:d2020abc-cas-membership-v1-oam-array \
  --output /tmp/cityverse-amf-oci
```

The exporter verifies uncompressed layer digests against the Docker rootfs,
then prints the OCI manifest digest. This differs from the Docker image ID.

## Verification and deployment boundary

Build gates run the consumer, context, common GMM, configuration and NGAP tests,
including retained CAS tests and an isolated HTTP/2 regression: repeated NRF
201 / 200 replies followed by an actual UDM registration request must preserve
the AMF ID. Membership/anonymous identity/owner replacement/concurrent census and HTTP
route tests additionally run with Go's race detector. The OAM regression checks
that an empty registered UE list returns `[]` and a populated list remains an
array. Tests do not contact the running network.

The runtime inherits the existing image's command, UID, certificates/config
directories and health behavior. This intentionally does not change runtime
hardening or replace Kubernetes readiness with a synthetic HTTP check.

Building does not import into Kubernetes, modify deployment values, restart
AMF, retry UE registration or push an image to a registry. A local build and
isolated client tests do not prove live interoperability with the deployed NFs.
