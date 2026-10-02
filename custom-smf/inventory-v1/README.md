# Pinned SMF authoritative context inventory

The maintained source is now the public fork
[`ki225/smf`](https://github.com/ki225/smf/tree/feature/cityverse-smf-inventory-v2)
at commit `f91c2cd4b2c78139050797b451f5e3dfc3b9047f`, on branch
`feature/cityverse-smf-inventory-v2`. Build the fork-based image with:

```sh
docker build --network=host -f Dockerfile.fork \
  -t cityverse/free5gc-smf:f91c2cd-inventory-v2 .
```

`Dockerfile.fork` checks out the exact commit, runs affected Go tests, and
builds the binary. The original `Dockerfile` and `smf-inventory.patch` remain
as a reproducible record of the change against pinned upstream; they are not
the preferred source for new images. The fork image was built, imported into
the dedicated kubeadm control-plane node, deployed by immutable OCI manifest
digest, and passed live single-UE validation on 2026-10-01. See
[`VALIDATION.md`](VALIDATION.md).

If the Docker build environment cannot reach the Go module proxy, build the
same committed fork on a host with Go 1.25.5 and package its Linux binary:

```sh
cd /path/to/smf-cityverse
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath \
  -o /path/to/5GCityVerse/artifacts/smf-fork-bin/smf ./cmd
go version -m /path/to/5GCityVerse/artifacts/smf-fork-bin/smf
docker build -f /path/to/5GCityVerse/custom-smf/inventory-v1/Dockerfile.fork-runtime \
  -t cityverse/free5gc-smf:f91c2cd-inventory-v2 \
  /path/to/5GCityVerse/artifacts/smf-fork-bin
```

Check that the binary metadata reports `GOOS=linux`, `GOARCH=amd64`,
`vcs.revision=f91c2cd4b2c78139050797b451f5e3dfc3b9047f`, and
`vcs.modified=false` before packaging. The runtime-only Dockerfile contains
no source checkout or tests, so retain the host test results with the build
record. The validated lab image is pinned as
`docker.io/cityverse/free5gc-smf@sha256:4a74014220f2f53cc7cbd6c67e015440c3a111ae86c0a4a16fa973f91504c762`.
That digest is only known to the retained lab node because the OCI archive was
imported into its containerd store; it is not evidence of a public registry push.

This asset patches only free5GC SMF commit
`2232d2992f204207e58830ac8ee55bf0cd832f92`, the SMF submodule pinned by the
project's free5GC v4.2.2 runtime. It adds one opt-in, read-only OAM route:

`GET /nsmf-oam/v1/sm-contexts`

The route is disabled (404) unless `CITYVERSE_SMF_INVENTORY_TOKEN` is set in
the SMF process. Requests must send that value as a bearer token; a missing or
incorrect token receives 401. The token must be provided through a Kubernetes
Secret, never committed to this repository or placed in a URL. Do not expose
the SMF OAM listener outside the cluster; the intended consumer is the backend
through an operator-approved in-cluster or port-forwarded connection.

The response is a sorted authoritative projection:

```json
{
  "SchemaVersion": "cityverse.smf-oam/v2",
  "InventoryComplete": true,
  "Consistency": "atomic-membership-and-projection",
  "BootEpoch": "36-character UUIDv4",
  "ObservedAt": "2026-10-01T00:00:00.000000000Z",
  "Count": 0,
  "Contexts": []
}
```

Every process-wide SM-context pool Store/Delete is serialized by one global
revisioned RW lock. A snapshot first records membership and revision, locks the
contexts in stable reference order, then reacquires the global read lock and
validates the revision. A concurrent Store/Delete forces a retry. Projection
runs while all selected context locks and the global read lock are held, so
`ObservedAt` is a linearization point for both membership and projected fields.
This does not claim that an unguarded `sync.Map.Range` is complete.

`BootEpoch` is a high-entropy UUID generated once per SMF process boot.
Consumers must reject malformed schemas, duplicate references, timestamps that
are stale or implausibly in the future, and observations whose boot epoch
changes inside one operation. Each non-empty entry contains `SmContextRef`,
`Supi`, `PDUSessionID`, `Dnn`, `Sst`, `Sd`, `AnType`, `PDUAddress`, and
`UpCnxState`. It does not claim AMF registration or UPF PFCP state.

Build from this directory with an explicit immutable image tag:

```sh
docker build --pull -t cityverse/free5gc-smf:2232d299-inventory-v2 .
```

For Kubernetes, use a registry distribution manifest digest that the target
node can pull, or an OCI manifest digest imported into that node's containerd
with the exact repository name. Docker's local image ID (`docker image inspect
.Id`) is **not** a substitute for `docker.io/cityverse/free5gc-smf@sha256:...`.
Do not set `smfInventoryImage` until the digest and node availability are
verified.

For an air-gapped lab, export a reviewed OCI archive and retain its manifest
digest as the configured identity; do not relabel a Docker local image ID as a
registry digest. Importing that archive into a VM/containerd, creating the
`cityverse-smf-inventory` Secret, enabling the backend supervisor flag, and
deploying or rolling out SMF are separate operator-approved actions. The
2026-10-01 lab validation completed those steps for `cityverse-kubeadm-lab`;
other runtimes remain unconfigured.

The Dockerfile checks the exact upstream commit, checks patch applicability,
runs the affected Go tests, and builds the SMF binary. Building needs network
access to GitHub and the Go module proxy. Runtime deployment and live validation
of the bearer/OAM network boundary are deliberately separate operator-approved
steps. Those checks passed in the dedicated lab; deployment elsewhere still
requires an independent node import or pull and live validation.
