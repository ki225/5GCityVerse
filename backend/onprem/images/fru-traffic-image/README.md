# Supported FreeRAN UE with native accounting iperf

The supported UE image is now
`docker.io/cityverse/free-ran-ue@sha256:3c4c87eefbfc3db4baef90394c621f192a61d2b345987a3f46f1fc16247614ba`.
Its exact base is `sha256:1b6d966a0016df5f543f3b132d9ae704946feb87bc79fd5540bde37f6d5af55c`.
The UE ELF remains SHA256 `804654933e8daf9d37dbf055eeb64856f289219b85cbd29f71be46a2ddfcbc4c`.
No UE/gNB binary, launcher/config file, command, entrypoint, user or environment
is replaced. The only appended file is `/usr/local/bin/iperf3`.

Build inside Ubuntu from the current checkout. The source archive must have
SHA256 `dd289b6700d3bc33eda7fa3ce6db217d6ca42239edbcb2e7f152bf7bf5c8a5aa`:
download URL: `https://codeload.github.com/esnet/iperf/tar.gz/refs/tags/3.21`.
The base must already exist in the commissioned node's `k8s.io` image cache;
the export command below obtains its OCI archive from that exact manifest.
This recipe neither downloads an unpinned base nor rebuilds/replaces the UE
driver. On a new node, first import the original commissioned base archive;
the local CityVerse base is not published on Docker Hub.

```bash
python3 backend/onprem/traffic_manager/build.py --iperf3-source /absolute/iperf-3.21.tar.gz
sudo ctr -n k8s.io images export --platform linux/amd64 --skip-manifest-json \
  /absolute/ue-base.oci.tar \
  docker.io/cityverse/free-ran-ue@sha256:1b6d966a0016df5f543f3b132d9ae704946feb87bc79fd5540bde37f6d5af55c
python3 backend/onprem/images/fru-traffic-image/build.py \
  --base-oci /absolute/ue-base.oci.tar --base-sha256 "$(sha256sum /absolute/ue-base.oci.tar | cut -d' ' -f1)" \
  --iperf3 "$PWD/backend/onprem/traffic_manager/iperf3" \
  --iperf-build-receipt "$PWD/.tmp/traffic-manager-build/iperf3-build.json" \
  --output /absolute/new-ue-image-build
```

The recipe requires the exact base manifest, verifies every inherited layer,
checks the source/both patch/binary hashes against the formal iperf build
receipt, and verifies unchanged runtime configuration and base layers. It
never imports an image, invokes UE main, starts a listener or sends traffic.
The validated iperf ELF used for the current manifest has SHA256
`a4a7a9d7795b8c901012e69f697d964945dc655427ec189633e91da968849a19`.
The receiver uses the same binary through the existing traffic-manager
Dockerfile's explicit `udp-single-listener` target.

Record the actual output digest; different build inputs/toolchain paths may
produce a different digest and require explicit pin review. Never relabel a
different manifest as the supported digest. Import the exact artifact into
each target node before using a freshly compiled private device profile:

```bash
sudo ctr -n k8s.io images import --platform linux/amd64 --digests /absolute/new-ue-image-build/free-ran-ue-iperf.oci.tar
sudo ctr -n k8s.io images tag docker.io/cityverse/free-ran-ue:stageA-iperf-20261105 \
  docker.io/cityverse/free-ran-ue@sha256:3c4c87eefbfc3db4baef90394c621f192a61d2b345987a3f46f1fc16247614ba
```

Both actual images were inspected with an explicit shell override and no
network test: `iperf3 --version` reported 3.21 and `--help` reported
`--json-stream`, `--forceflush` and `--bidir`. These probes and the accounting
patch recipe do not prove live accounting clocks, UE attach, PDU, throughput,
physical capacity or SLA. Those require the separately authorized native flow
stage. The gNB-only NAS-length image remains a separate pin and is not used
as the UE base.
