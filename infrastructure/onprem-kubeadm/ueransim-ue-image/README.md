# UE-only category-event image (build-only)

**Reconstructed pinned-v3.2.7 replacement, build-only.** Original pinned image's
actual nr-ue reports v3.2.7, but the official recipe cloned moving master without
a SHA. The original binary's exact source is UNKNOWN. This explicitly approved
source reconstruction is not claimed identical to that opaque build. Earlier
v3.2.8 build was stopped; its artifacts remain intact. Evidence:
`.cache/kubeadm-lab/ueransim-original-image-provenance.md`.

This package builds exact UERANSIM v3.2.7 `1d1e154f869260b5e98f6905827b1bd9b8663afc`
with reviewed patch SHA256 `a029ae14970f8a554cedb430c32897012fdbee8688c28f233730b852eb1515da`.
It replaces only `/ueransim/nr-ue` in the original pinned free5GC UERANSIM image.
It does not change or deploy gNBs, distribute images, submit UE intent, or prove capacity.

## Inputs and build

- Builder: official Debian 11 amd64 manifest `sha256:70509c95d1857a3704c0a5d92ee2e0adac95f612a9386889d70760bfd7c1ebba`, actually resolved from `debian:bullseye-slim`.
- Runtime: `free5gc/ueransim:v4.0.1@sha256:4a6745b0c9f0c60173833f8bef89816324e84636e220917bdc682555a299e8ba`.
- GCC 10 / Debian 11 glibc compatibility, not the Ubuntu 24 source-fixture executable.
- Direct build dependencies are version-pinned from the actual Debian repository response. All builder repositories use official snapshot timestamp `20260824T000000Z`, matching the pinned base's documented snapshot date. Historical Release expiry checks are disabled only for these snapshot entries; signature verification remains enabled. Byte-for-byte compiler reproducibility is not claimed without a second rebuild.

Run on a Linux Docker host from the repository:

```console
python3 infrastructure/onprem-kubeadm/ueransim-ue-image/build.py --source .cache/ueransim-category-event-source --output /tmp/cityverse-ue-category-build
# Review plan, then use the same command with --execute and a new output directory.
```

The source is exported by exact git object (not dirty working files); the entire reviewed patch is hash-checked before execution and again inside the builder. The build context allowlist contains only the Dockerfile, source archive and patch. Build uses host networking solely to work around known Docker bridge package-download resets; smoke tests must use `--network none`. No host packages are installed.

Artifacts include inputs/source hash, build log, image inspect, Docker archive and an OCI-layout archive. `oci-receipt.json` contains the SHA256 of the actual emitted OCI manifest (uncompressed layer media types); this is distinct from the Docker config ID. No registry push is performed. OCI import compatibility must be verified separately before distribution.

OCI index annotations now use the fully qualified `docker.io/cityverse/ueransim-ue:v327-category-a029ae14` tag. The historical build03 archive used a short tag: kubelet inventory normalized its display, but actual containerd metadata lacked the full tag required during CRI container creation (gen92 failed before nr-ue started). Existing archives therefore require an explicit full-tag alias pointing to the verified manifest, with `io.cri-containerd.image=managed`; do not assume inventory display proves lookup usability. The authorized RAN-only alias correction and unchanged manifest/config hashes are recorded in `.cache/kubeadm-lab/alias-fix-01/receipt.json`. No rebuild or repeat import was performed. Changing only this index annotation does not change the OCI manifest/config/layer bytes or their digests.

## Validation and intentional deviations

Local build03 completed successfully. Isolated smoke passed: original/new help and version outputs exactly match, both intentionally return **1** (`src/utils/options.cpp` calls `status(1)`), stderr empty; glibc 2.31 and all dynamic dependencies resolved. Do not require exit 0 for these official CLI options. Original `nr-gnb` and `nr-cli` SHA256 remain unchanged; image Config is identical except the three provenance labels; original rootfs layer prefix is unchanged and the added layer contains only the regular file `ueransim/nr-ue`. Eight pure manifest comparisons (four slices, traffic sidecar on/off) found the UE image field was the only difference. No Kubernetes operations were used.

Actual build artifacts: `/tmp/cityverse-ue-category-build-03/`; compact receipts and extracted binary: `.cache/kubeadm-lab/ueransim-ue-image-v327/`. Source archive SHA256 equals the independent v3.2.7 fixture's `3d528e0d1aedd76ea3bb8b072f2c5b94d7b53d494fe2dae8b15deefbea5977d5`.

- Actual emitted OCI manifest: `sha256:9b6a596f1af02e609f8fbf83d1a5c32a45703fe3d16f35ad2cd483ab68efc1f7`.
- Docker/config ID (different object): `sha256:93c3fbfe53ac7668be5a5ff9f16febc2d0927449ae0cc1eeb54a057a753358dd`.
- New nr-ue SHA256: `f8c7a9617bccbd90936090b1f6af78ba2d51e94e3048357eefac7aa4d22d094e`.
- Preserved nr-gnb: `a6966fff230b8f8d51d1df70300f74ac75fbc4d92f7fadef630db60a998730d1`.
- Preserved nr-cli: `4669e3ce64706d1cd657158eafd2a3ca6dc16e14f35aa7f7679da4cfc080fbae`.
- Docker size: original 157,688,419 bytes, candidate 162,320,259 bytes (+4,631,840); compiler not included. No reduction claim.

Validation: pinned hadolint v2.14.0 container (`sha256:27086352fd5e1907ea2b934eb1023f217c5ae087992eb59fde121dce9c9ff21e`) initially reported one DL4006 warning. Added builder-only pipefail SHELL, reran: exit 0, no warnings/errors. Primary skill installer was not executed because host-tool installation is forbidden; container fallback used. Checkov and CVE scanning were unavailable/skipped, so security validation is PARTIAL, not a clean vulnerability assessment. Manual review found no credentials/new exposed ports/runtime configuration changes. Existing-root posture remains the explicit approved exception below.

Preserve build01 apt404 failure and build02 version-mismatch cancellation logs. The first smoke harness incorrectly expected help exit 0; source review corrected that assertion without modifying the binary or concealing its actual exit code. OCI blob sizes/hashes were read back by the local smoke script. Native PDU behavior is not established by this build.

Separately authorized RAN-only import completed on `192.168.240.14`, containerd namespace `k8s.io`. Exact reference: `docker.io/cityverse/ueransim-ue@sha256:9b6a596f1af02e609f8fbf83d1a5c32a45703fe3d16f35ad2cd483ab68efc1f7`. Remote manifest/config/final-layer bytes and extracted nr-ue hash match local artifacts. RAN lacks crictl: direct `inspecti` was unavailable, so the verified fallback is kubelet `Node.status.images` (CRI image inventory), showing the canonical digest and tag. No tool installation or repeat import. Original image retained; no Pod, UE or gNB started/restarted by this task. Receipt: `.cache/kubeadm-lab/ueransim-ue-image-v327-ran-import/receipt.json`, alongside raw manifest/config JSON. The OCI final-layer digest is `sha256:51a12a8280bb62d135953ae83474e6a74d2c47e8d2e81b42d7d49073d7a3fba8`.

| Rule | Decision and boundary |
| --- | --- |
| Non-root runtime / minimal replacement OS | Intentionally retain original root/user/OS configuration for this narrow compatibility patch. No extra capabilities, users, commands or rootfs packages. Review before any deployment. |
| New HEALTHCHECK / ENTRYPOINT / CMD / EXPOSE | Intentionally omitted: preserve inherited Config byte-for-byte except labels; existing Pod command remains authoritative. |
| Security scanner | No host-tool install allowed; use existing pinned hadolint container. Checkov/CVE scan is skipped if unavailable, never represented as clean. |
| Size optimization | Multi-stage keeps the compiler out of runtime but retains the old binary in its immutable base layer. No speculative size reduction claim. |

Future opt-in uses existing `CITYVERSE_ONPREM_UERANSIM_IMAGE` driver override only, with the verified manifest reference. Do not change the shared UERANSIM lock: gNBs must retain their original image. A manifest equality check must show the UE `image` field is the only Pod-template difference. Rollback is removing that override for subsequent zero-UE starts; never replace a running UE implicitly.
